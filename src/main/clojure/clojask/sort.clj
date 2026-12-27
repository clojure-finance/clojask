(ns clojask.sort
  "External (larger-than-memory) sort of the rows of a dataframe's input."
  (:require [clojask-io.input :as input]
            [clojask-io.output :as output]
            [clojure.java.io :as io]
            [clojask.groupby :as groupby]
            [clojask.utils :as u])
  (:import [java.io Writer]
           [java.util ArrayList Arrays Comparator PriorityQueue]))

;; The rows are read chunk by chunk. Each chunk is sorted in memory and, unless
;; it is the only one, written to a temporary file; the files are then merged.
;; A row travels with its key, the parsed cells that it is sorted by, so a
;; cell is parsed once per pass and not once per comparison.

(def ^:private max-chunk
  "Roughly how many bytes of rows are sorted in memory at a time."
  (quot (.maxMemory (Runtime/getRuntime)) 8))

(def ^:private max-merged
  "How many temporary files are merged at a time; each one is open."
  256)

(defn- row-size
  "A rough upper bound of the bytes that row and its key take on the heap."
  [row]
  (reduce (fn [size cell]
            (+ size 64 (if (string? cell) (* 2 (.length ^String cell)) 32)))
          128
          row))

(defn- key-of
  "A function from a row to its key. order has, for each sort key,
   [descending? column-index parser], the parser nil if the column has no
   type. A row too short to have the column has nil there."
  [order]
  (fn [row]
    (mapv (fn [[_ index parser]]
            (let [cell (nth row index nil)]
              (if parser (parser cell) cell)))
          order)))

(defn- key-comparator
  "Compares two keys made by key-of."
  ^Comparator [order]
  (let [descending (mapv first order)
        n (count order)]
    (fn [a b]
      (loop [i 0]
        (if (= i n)
          0
          (let [c (compare (nth a i) (nth b i))]
            (cond
              (zero? c) (recur (inc i))
              (nth descending i) (- c)
              :else c)))))))

(defn- write-rows
  "Write rows to a new temporary file in dir and return its path. Rows of
   strings are written as CSV, anything else (the cells of an Excel sheet,
   say) as EDN, which is slower to read back but keeps the values."
  [dir n text? rows]
  (let [path (str dir n (if text? ".csv" ".edn"))]
    (with-open [^Writer wtr (io/writer path)]
      (if text?
        (output/write-csv wtr rows ",")
        (doseq [row rows]
          (.write wtr (str (vec row) "\n")))))
    path))

(defn- read-rows
  "{:data rows :close f} for a file that write-rows wrote."
  [^String path]
  (if (.endsWith path ".csv")
    (input/csv-local path :sep ",")
    (let [rdr (io/reader path)]
      {:data (map groupby/read-row (line-seq rdr))
       :close #(.close rdr)})))

(defn- merge-files
  "Call (write rows) with the rows of the sorted files at paths, merged, a
   batch at a time. Equal rows stay in the order of paths."
  [paths key-of ^Comparator compare-keys write]
  (let [closers (ArrayList.)
        ;; an entry: the key of the next row of a file, the row, the rows
        ;; after it and the position of the file
        queue (PriorityQueue. (max 1 (count paths))
                              ^Comparator (fn [[a-key _ _ a-file] [b-key _ _ b-file]]
                                            (let [c (.compare compare-keys a-key b-key)]
                                              (if (zero? c) (compare a-file b-file) c))))
        offer (fn [rows file]
                (when-let [rows (seq rows)]
                  (.add queue [(key-of (first rows)) (first rows) (rest rows) file])))
        batch (ArrayList.)
        write-batch (fn []
                      (write (vec batch))
                      (.clear batch))]
    (try
      ;; the rows of a file are not held on to here, only by their entry
      (dotimes [file (count paths)]
        (let [{:keys [data close]} (read-rows (nth paths file))]
          (.add closers close)
          (offer data file)))
      (loop []
        (when-let [[_ row rows file] (.poll queue)]
          (.add batch row)
          (when (<= 1000 (.size batch))
            (write-batch))
          (offer rows file)
          (recur)))
      (write-batch)
      (finally
        (doseq [close closers]
          (close))))))

(defn- sorted-entries
  "The [key row] pairs in pending as a sorted array. The sort is stable."
  ^objects [^ArrayList pending ^Comparator compare-keys]
  (doto (.toArray pending)
    (Arrays/sort ^Comparator (fn [a b] (.compare compare-keys (nth a 0) (nth b 0))))))

(defn- sorted-chunks
  "Read rows chunk by chunk. Returns [entries paths n]: the sorted [key row]
   pairs of the last chunk, the files of the chunks before it, written by
   (save entries), and the number of rows."
  [rows key-of compare-keys save]
  (let [pending (ArrayList.)]
    (loop [rows (seq rows)
           size 0
           paths []
           n 0]
      (cond
        (nil? rows)
        [(sorted-entries pending compare-keys) paths n]

        (> size (long max-chunk))
        (let [path (save (sorted-entries pending compare-keys))]
          (.clear pending)
          (recur rows 0 (conj paths path) n))

        :else
        (let [row (first rows)]
          (.add pending [(key-of row) row])
          (recur (next rows) (+ size (long (row-size row))) paths (inc n)))))))

(defn- text?
  [rows]
  (every? #(every? string? %) rows))

(defn- merged-down
  "paths, merged group by group into fewer files until no more than
   max-merged are left."
  [paths key-of compare-keys dir counter]
  (if (<= (count paths) (long max-merged))
    paths
    (recur (mapv (fn [group]
                   (let [text? (every? #(.endsWith ^String % ".csv") group)
                         path (str dir (vswap! counter inc) (if text? ".csv" ".edn"))]
                     (with-open [^Writer wtr (io/writer path)]
                       (merge-files group key-of compare-keys
                                    (fn [rows]
                                      (if text?
                                        (output/write-csv wtr rows ",")
                                        (doseq [row rows]
                                          (.write wtr (str (vec row) "\n")))))))
                     (run! io/delete-file group)
                     path))
                 (partition-all max-merged paths))
           key-of compare-keys dir counter)))

(defn sort-rows
  "Write the rows that open gives, sorted, to the new file at path with out,
   a function of a writer and rows, below the header row if there is one.
   open returns {:data rows :close f or nil :header row or nil}. order has,
   for each sort key, [descending? column-index parser]; rows with equal
   keys keep their order. Temporary files go to a directory under .clojask/,
   deleted at the end."
  [open out path order]
  (let [dir (u/make-temp-dir)
        key-of (key-of order)
        compare-keys (key-comparator order)
        counter (volatile! 0)
        rows-of (fn [entries] (map #(nth % 1) entries))
        save (fn [entries]
               (let [rows (rows-of entries)]
                 (write-rows dir (vswap! counter inc) (text? rows) rows)))]
    (try
      ;; the temporary files hold printed rows, so a *print-length* set at
      ;; the REPL must not cut them
      (binding [*print-length* nil *print-level* nil *print-readably* true]
        (let [{:keys [data close header]} (open)
              [entries paths n] (try
                                  (sorted-chunks data key-of compare-keys save)
                                  (finally
                                    (when close (close))))]
          (with-open [wtr (io/writer path)]
            (when header
              (out wtr [header]))
            (if (= [] paths)
              (doseq [rows (partition-all 1000 (rows-of entries))]
                (out wtr rows))
              (let [paths (if (zero? (alength ^objects entries)) paths (conj paths (save entries)))]
                (merge-files (merged-down paths key-of compare-keys dir counter)
                             key-of compare-keys #(out wtr %)))))
          (str "Sorted in total " n " rows.")))
      (finally
        (u/delete-temp-dir dir)))))
