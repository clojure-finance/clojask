(ns clojask.utils
  "Utility functions used in dataframe."
  (:require [clojure.string :as str]
            [clojure.java.io :as io])
  (:import (java.lang ProcessHandle)
           (java.nio.file Files)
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

(defn get-key
  [row types key-index key]
  (let [index (get key-index key)]
    (if (contains? types index)
      ((get types index) (.get row index))
      (.get row index))))

(defn get-val
  [row types index]
  (map (fn [_] (if-let [parser (get types _)]
                 (parser (nth row _))
                 (nth row _)))
       index))

(defn eval-res
  [row types formats operations index]
  (let [opr-vec (get operations index)
        vals (get-val row types (first opr-vec))]
    (loop [res vals oprs (rest opr-vec)]
      (if (= (count oprs) 0)
        (first res)
        (let [opr (first oprs)
              rest (rest oprs)]
          (recur [(apply opr res)] rest))))))

(defn eval-res-ne
  [row types formats operations index]
  (try
    (let [opr-vec (get operations index)
          vals (get-val row types (first opr-vec))]
      (loop [res vals oprs (rest opr-vec)]
        (if (= (count oprs) 0)
          (first res)
          (let [opr (first oprs)
                rest (rest oprs)]
            (recur [(apply opr res)] rest)))))
    (catch Exception e nil)))

(defn filter-check
  [filters types row]
  (if (= filters [])
    true
    (loop [filters filters]
      (let [com (first filters)
            rem (rest filters)]
        (if (= com nil)
          true
          (do
            (if (apply (first com) (get-val row types (nth com 1)))
              (recur rem)
              false)))))))

(defn- date-functions
  "The parser and formatter of a date column. Without a pattern the format
   is yyyy-MM-dd and a cell that does not parse becomes nil; with one, it
   throws."
  [pattern]
  (let [parse (fn [string] (.parse (java.text.SimpleDateFormat. (or pattern "yyyy-MM-dd")) string))]
    [(if pattern
       parse
       (fn [string]
         (try
           (parse string)
           (catch Exception _ nil))))
     (fn [date]
       (if (= (type date) java.util.Date)
         (.format (java.text.SimpleDateFormat. (or pattern "yyyy-MM-dd")) date)
         date))]))

(def type-operation-map
  "For each type name, a function from the pattern after the colon (or nil)
   to the type's parser and formatter."
  {"int" (fn [_] [(fn [string]
                    (try
                      (Integer/parseInt string)
                      (catch Exception _ nil)))
                  str])
   "double" (fn [_] [(fn [string]
                       (try
                         (Double/parseDouble string)
                         (catch Exception _ nil)))
                     str])
   "string" (fn [_] [identity str])
   "date" date-functions
   "datetime" date-functions})

(defn is-in
  [col dataframe]
  (if (contains? (.getKeyIndex (:col-info dataframe)) col)
    true
    false))

(defn is-out
  [col dataframe]
  (if (contains? (.getKeyIndex (:col-info dataframe)) col)
    false
    true))

(defn are-in
  "return should be [] if all in"
  [cols dataframe]
  (filter (fn [col] (is-out col dataframe)) cols))

(defn are-out
  "return should be [] if all out"
  [cols dataframe]
  (filter (fn [col] (is-in col dataframe)) cols))

(defn make-temp-dir
  "Create a directory under .clojask/ for the temporary files of one
   compute and return its path, ending in a slash. Its name starts with the
   id of this process, for delete-stale-temp-dirs."
  []
  (let [root (io/file "./.clojask")]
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
  (doseq [dir (.listFiles (io/file "./.clojask"))]
    (when-let [[_ pid] (re-matches #"(\d{1,18})-\d+" (.getName dir))]
      (when-not (running? (parse-long pid))
        (delete-temp-dir dir)))))

(defn init-file
  "Prepare a compute or sort that writes to out-dir, nil for none: delete
   the old output and what crashed runs left under .clojask/."
  [out-dir]
  (when out-dir
    (io/delete-file out-dir true))
  (.mkdirs (io/file "./.clojask"))
  (delete-stale-temp-dirs))

(defn formatters-by-position
  "Formatters keyed by position in indices instead of by column index.
   Columns not in indices are dropped, so a formatter cannot land on
   whichever column now sits at its old index."
  [formatters indices]
  (into {} (keep-indexed (fn [i col] (when-let [f (get formatters col)] [i f])) indices)))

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
  "Check for duplicated column names and return a column names list w/o duplicates"
  [colNames]
  (if (not= (count (distinct colNames)) (count colNames))
    (do
      (println "WARNING: Duplicated columns found")
      (let [colNames-var (atom colNames)
            duplicate-list (into (sorted-map) (clojure.core/filter #(> (last %) 1) (frequencies (deref colNames-var))))
            counter (atom {})]
        (doseq [duplicate-col duplicate-list]
          (swap! counter assoc (first duplicate-col) (atom 0)))
        (doseq [col colNames]
          (if (contains? duplicate-list col)
            (reset! colNames-var (map #(if (= % col)
                                         (do
                                           (swap! (get @counter col) inc)
                                           (str % (deref (get @counter col))))
                                         %) (deref colNames-var)))))
        (deref colNames-var)))
    colNames))

(defn proc-groupby-key-each
  [pair]
  (if (coll? pair)
    (if (and (= 2 (count pair)) (fn? (first pair)) (string? (nth pair 1)))
      pair
      (if (and (= 1 (count pair)) (string? (first pair)))
        [nil pair]
        (throw (Exception.))))
    (if (string? pair)
      [nil pair]
      (throw (Exception.)))))

(defn proc-groupby-key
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
    (catch Exception e nil)))

(defn get-func-str
  [func]
  (let [func-str (str func)]
    (str/replace (str/replace (subs func-str  0 (str/last-index-of func-str "@")) "$" "/") "_" "-")))

(def encoder (Base64/getUrlEncoder))
(def decoder (Base64/getUrlDecoder))

(defn encode-str
  [s]
  (.encodeToString encoder (.getBytes s)))

(defn decode-str
  [s]
  (String. (.decode decoder s)))
