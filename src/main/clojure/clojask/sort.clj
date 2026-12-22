(ns clojask.sort
  "External (larger-than-memory) sort of a CSV file."
  (:require [clojure.java.io :as io]
            [clojask.utils :as u])
  (:import [com.google.code.externalsorting.csv CsvExternalSort CsvSortOptions$Builder]
           [java.io File]))

(defn use-external-sort
  "Sort the CSV file at input into output with comp, a comparator over
   parsed rows. The first row stays on top if header?. Temporary chunks go
   to a directory under .clojask/, deleted at the end."
  [input output comp header?]
  ;; clean the output file
  (with-open [wtr (io/writer output)]
    (.write wtr ""))
  (let [input (File. input)
        output (File. output)
        sort-option (let [builder (CsvSortOptions$Builder. comp CsvExternalSort/DEFAULTMAXTEMPFILES (* 5 (CsvExternalSort/estimateAvailableMemory)))]
                      (.numHeader builder (if header? 1 0))
                      (.skipHeader builder false)
                      (.build builder))
        header (java.util.ArrayList.)
        temp-dir (u/make-temp-dir)]
    (try
      (let [file-list (CsvExternalSort/sortInBatch input (File. temp-dir) sort-option header)]
        (str "Sorted in total " (CsvExternalSort/mergeSortedFiles file-list output sort-option true header) " rows."))
      (finally
        (u/delete-temp-dir temp-dir)))))
