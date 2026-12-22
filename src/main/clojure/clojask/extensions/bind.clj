(ns clojask.extensions.bind
  "Bind several dataset files together into one dataframe."
  (:require [clojask.dataframe :as ck]
            [clojask-io.input :refer [read-file]]))

(defn- bound
  "A dataframe over files, whose rows are (combine rows-of-each-file).
   Reads every file with the options opts of read-file."
  [files combine & opts]
  (ck/dataframe
   (fn []
     (let [opened (mapv #(apply read-file % :stat true opts) files)
           sizes (map :size opened)]
       {:clojask-io true
        :paths files
        :data (combine (map :data opened))
        :size (when (every? some? sizes) (reduce + sizes))
        :close (fn [] (run! #((:close %)) opened))}))))

(defn- side-by-side
  [tables]
  (apply map (comp vec concat) tables))

(defn- on-top
  "The rows of the first table, then those of the others without their
   header."
  [[table & tables]]
  (concat table (mapcat rest tables)))

(defn cbind-csv
  "Joins some csv files into a new dataframe by columns"
  [a b & cs]
  (bound (list* a b cs) side-by-side :format "csv"))

(defn cbind
  "Joins some dataset files into a new dataframe by columns. The format of
   each file follows its extension."
  [a b & cs]
  (bound (list* a b cs) side-by-side))

(defn rbind-csv
  "Joins some csv files into a new dataframe by rows, with the header names
   of the first file"
  [a b & cs]
  (bound (list* a b cs) on-top :format "csv"))

(defn rbind
  "Joins some dataset files into a new dataframe by rows, with the header
   names of the first file. The format of each file follows its extension."
  [a b & cs]
  (bound (list* a b cs) on-top))
