(ns clojask.utils
  "Utility functions used in dataframe."
  (:require [clojure.string :as str]
            [clojure.java.io :as io])
  (:import (java.io FileNotFoundException)
           (java.lang ProcessHandle)
           (java.nio.file CopyOption Files StandardCopyOption)
           (java.nio.file.attribute FileAttribute)
           (java.util Base64)))

(defn gets
  "unlike core/get, get elements from indices"
  [coll indices]
  (mapv #(nth coll %) indices)
  )

(defn gets-format
  "gets with format"
  [coll indices formatters]
  (mapv (fn [_] 
          (let [val (nth coll _)]
            (if-let [formatter (get formatters _)]
              (formatter val)
              val))) indices)
  )

(defn evaluator
  "A function from a row to the value of the column at index: its input
   cells, parsed, then passed through its operations. The first operation
   gets every input cell, each further one the value so far. Made once for
   many rows, so that a cell costs no lookups of what to do with it."
  [types operations index]
  (let [[inputs & oprs] (get operations index)
        cell (fn [i]
               (if-let [parser (get types i)]
                 (fn [row] (parser (nth row i)))
                 (fn [row] (nth row i))))
        cells (mapv cell inputs)
        input (case (count cells)
                0 (constantly nil)
                1 (first cells)
                (if oprs
                  (let [opr (first oprs)]
                    (fn [row] (apply opr (map #(% row) cells))))
                  (first cells)))
        ;; the operations that get one value
        oprs (vec (if (< 1 (count cells)) (rest oprs) oprs))]
    (case (count oprs)
      0 input
      1 (let [opr (nth oprs 0)]
          (fn [row] (opr (input row))))
      (fn [row] (reduce (fn [value opr] (opr value)) (input row) oprs)))))

(defn eval-res
  "The value of the column at index for row; see evaluator."
  [row types operations index]
  ((evaluator types operations index) row))

(defn calculated-columns
  "The indices of the columns that operate added, as a set: those that are
   not made from the input cell at their own index."
  [operations]
  (into #{} (keep (fn [[i description]] (when (not= [i] (first description)) i))) operations))

(defn filter-checker
  "A function that tells whether a row passes every filter, a pair of a
   predicate and the indices of its columns. A predicate gets the parsed input
   cells, except for the columns in calculated, where it gets
   (value-of row index). Made once for many rows, like evaluator."
  [filters types calculated value-of]
  (let [cell (fn [i]
               (cond
                 (calculated i) (fn [row] (value-of row i))
                 (get types i) (let [parser (get types i)]
                                 (fn [row] (parser (nth row i))))
                 :else (fn [row] (nth row i))))
        check (fn [[predicate index]]
                (let [cells (mapv cell index)]
                  (case (count cells)
                    1 (let [a (nth cells 0)]
                        (fn [row] (predicate (a row))))
                    2 (let [a (nth cells 0)
                            b (nth cells 1)]
                        (fn [row] (predicate (a row) (b row))))
                    (fn [row] (apply predicate (map #(% row) cells))))))
        checks (mapv check filters)]
    (case (count checks)
      0 (constantly true)
      1 (nth checks 0)
      (fn [row] (every? #(% row) checks)))))

(defn blank-cell?
  "Whether an input cell holds nothing, as opposed to something unreadable."
  [cell]
  (or (nil? cell) (and (string? cell) (str/blank? cell))))

;; The parsers of set-type. A cell is a string, except from an Excel sheet or
;; a function, where it may already be a number or a date.

(defn parse-int
  "cell as a long, nil if it is not a whole number that fits in one."
  [cell]
  (cond
    (string? cell) (parse-long cell)
    (number? cell) (let [n (try (long cell) (catch Exception _ nil))]
                     (when (and n (== n cell)) n))))

(defn parse-decimal
  "cell as a double, nil if it is not a number."
  [cell]
  (cond
    (string? cell) (parse-double cell)
    (number? cell) (double cell)))

(defn- date-format
  "A function that returns the calling thread's SimpleDateFormat of pattern:
   one cannot be shared between threads, and making one per cell is slow. It
   is strict, so that a date that does not exist, 2020-02-31, does not parse
   instead of becoming 2020-03-02."
  [^String pattern]
  (let [formats (ThreadLocal/withInitial
                 (reify java.util.function.Supplier
                   (get [_] (doto (java.text.SimpleDateFormat. pattern)
                              (.setLenient false)))))]
    (fn [] (.get formats))))

(def ^:private iso-date-format (date-format "yyyy-MM-dd"))

(defn- parse-date-with
  "cell as a date; throws if it does not match format, a date-format."
  [format cell]
  (if (instance? java.util.Date cell)
    cell
    (.parse ^java.text.SimpleDateFormat (format) cell)))

(defn parse-iso-date
  "cell as a date, nil if it does not match yyyy-MM-dd."
  [cell]
  (try
    (parse-date-with iso-date-format cell)
    (catch Exception _ nil)))

(def lenient-parsers
  "The parsers that return nil for a cell that they cannot read, with the name
   of their type. compute warns about such cells."
  {parse-int "int"
   parse-decimal "double"
   parse-iso-date "date"})

(defn- date-functions
  "The parser and formatter of a date column. A blank cell becomes nil.
   Without a pattern the format is yyyy-MM-dd and a cell that does not parse
   becomes nil too; with one, it throws."
  [pattern]
  (let [format (if pattern (date-format pattern) iso-date-format)]
    [(if pattern
       (fn [cell]
         (when-not (blank-cell? cell)
           (parse-date-with format cell)))
       parse-iso-date)
     (fn [date]
       (if (= (type date) java.util.Date)
         (.format ^java.text.SimpleDateFormat (format) date)
         (str date)))]))

(def type-operation-map
  "For each type name, a function from the pattern after the colon (or nil)
   to the type's parser and formatter."
  {"int" (fn [_] [parse-int str])
   "double" (fn [_] [parse-decimal str])
   "string" (fn [_] [identity str])
   "date" date-functions
   "datetime" date-functions})

(defn is-in
  [col dataframe]
  (contains? (.getKeyIndex (:col-info dataframe)) col))

(defn is-out
  [col dataframe]
  (not (is-in col dataframe)))

(defn are-in
  "return should be [] if all in"
  [cols dataframe]
  (filter (fn [col] (is-out col dataframe)) cols))

(defn are-out
  "return should be [] if all out"
  [cols dataframe]
  (filter (fn [col] (is-in col dataframe)) cols))

(defn temp-root
  "The directory that holds the temporary files: .clojask/ in the directory
   that the system property clojask.temp-dir names, else in the working
   directory."
  ^java.io.File []
  (io/file (or (System/getProperty "clojask.temp-dir") ".") ".clojask"))

(defn make-temp-dir
  "Create a directory under .clojask/ for the temporary files of one
   compute and return its path, ending in a slash. Its name starts with the
   id of this process, for delete-stale-temp-dirs."
  []
  (let [root (temp-root)]
    (.mkdirs root)
    (str (Files/createTempDirectory (.toPath root)
                                    (str (.pid (ProcessHandle/current)) "-")
                                    (make-array FileAttribute 0))
         "/")))

(defn delete-temp-dir
  "Delete dir and everything in it. Files that cannot be deleted are left
   for delete-stale-temp-dirs."
  [dir]
  (doseq [file (reverse (file-seq (io/file dir)))]
    (io/delete-file file true)))

(defn- running?
  [pid]
  (let [process (ProcessHandle/of pid)]
    (and (.isPresent process) (.isAlive ^ProcessHandle (.get process)))))

(defn delete-stale-temp-dirs
  "Delete the temporary directories of processes that are gone, left behind
   when a JVM is killed during a compute. Those of a running process may be
   in use, so they stay."
  []
  (doseq [dir (.listFiles (temp-root))]
    (when-let [[_ pid] (re-matches #"(\d{1,18})-\d+" (.getName dir))]
      (when-not (running? (parse-long pid))
        (delete-temp-dir dir)))))

(defn prepare-temp-root
  "Make sure that .clojask/ exists, without what crashed runs left there."
  []
  (.mkdirs (temp-root))
  (delete-stale-temp-dirs))

(defn replace-file
  "Call (write temp-path) and, once it returns, move the file it wrote to
   path, so that a failure leaves what was at path alone. The temporary file
   is next to path, since a move between file systems is a copy. Something at
   path that is not a regular file, such as /dev/null, is written directly.
   Returns what write returned."
  [path write]
  (let [file (.getAbsoluteFile (io/file path))
        temp (io/file (str file ".clojask-tmp"))]
    (when-not (.isDirectory (.getParentFile file))
      (throw (FileNotFoundException. (str "The folder of the output file " path " does not exist."))))
    (if (and (.exists file) (not (.isFile file)))
      (write path)
      (try
        (io/delete-file temp true) ;; of a run that was killed
        (let [result (write (str temp))]
          (Files/move (.toPath temp) (.toPath file)
                      (into-array CopyOption [StandardCopyOption/REPLACE_EXISTING]))
          result)
        (finally
          (io/delete-file temp true))))))

(def ^:private worker-outputs
  "The output functions that in-workers marked. Not their metadata: a
   function with metadata is a wrapper that keeps its arguments for as long
   as the call lasts, and so every row of a lazy sequence that it writes."
  (java.util.Collections/synchronizedMap (java.util.WeakHashMap.)))

(defn in-workers
  "output, a function of a writer and rows, marked as one that the workers
   may call on a writer of their own: it only writes its rows to the writer."
  [output]
  (when output
    (.put ^java.util.Map worker-outputs output true)
    output))

(defn in-workers?
  [output]
  (boolean (and output (.get ^java.util.Map worker-outputs output))))

(defn formatters-by-position
  "Formatters keyed by position in indices instead of by column index.
   Columns not in indices are dropped, so a formatter cannot land on
   whichever column now sits at its old index."
  [formatters indices]
  (into {} (keep-indexed (fn [i col] (when-let [f (get formatters col)] [i f])) indices)))

(defn error-text
  "The message of e, or its class if it has none."
  [^Throwable e]
  (or (.getMessage e) (.getName (class e))))

(defn get-type-string
  [x]
  (if (not= x nil)
   (subs (str (type x)) 6)
    "nil"))

(defn get-type-string-vec
  [col]
  (let [types (mapv get-type-string col)
        types (sort (vec (set types)))]
    (str/join " & " types)))

(defn check-duplicate-col
  "colNames with a number appended to each name that occurs more than once:
   the smallest that makes it unique."
  [colNames]
  (let [occurs (frequencies colNames)]
    (if (every? #(= 1 %) (vals occurs))
      colNames
      (do
        (println "WARNING: Duplicated columns found")
        (first
         (reduce (fn [[names taken] col]
                   (let [col (if (= 1 (occurs col))
                               col
                               (first (remove taken (map #(str col %) (iterate inc 1)))))]
                     [(conj names col) (conj taken col)]))
                 [[] (set colNames)]
                 colNames))))))

(defn proc-groupby-key-each
  [pair]
  (if (coll? pair)
    (if (and (= 2 (count pair)) (fn? (first pair)) (string? (nth pair 1)))
      pair
      (if (and (= 1 (count pair)) (string? (first pair)))
        [nil (first pair)]
        (throw (Exception.))))
    (if (string? pair)
      [nil pair]
      (throw (Exception.)))))

(defn proc-groupby-key
  "The keys given to group-by or a join as [function column-name] pairs, the
   function nil if there is none; nil if input is malformed."
  [input]
  (try
    (if (coll? input)
    ;; it is a collection
      (if (fn? (first input))
        (if (= 2 (count input))
          [input]
          nil)
        (mapv proc-groupby-key-each input))
      (if (string? input)
        [[nil input]]
        nil))
    (catch Exception _ nil)))

(defn encode-str
  "The URL-safe Base64 of s."
  [^String s]
  (.encodeToString (Base64/getUrlEncoder) (.getBytes s "UTF-8")))
