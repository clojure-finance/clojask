(ns clojask.groupby
  "Rows grouped by key, for group-by and joins: in memory or in temporary
   files."
  (:require [clojure.java.io :as io]
            [clojask.utils :as u])
  (:import [java.util ArrayList]))

(defprotocol Groups
  "One thread adds every row; after that any thread may read."
  (add-row [groups key row] "Append row, a vector, to the group of key.")
  (group-keys [groups] "The keys, in the order in which they first came up.")
  (group-rows [groups key] "The rows of the group of key, nil if there is none.")
  (delete-groups [groups] "Delete the temporary files, if any."))

(defn append-row
  "Append row to the group file at path as one line of EDN."
  [path row]
  (with-open [wtr (io/writer path :append true)]
    (.write wtr (str row "\n"))))

(defn- read-rows
  [path]
  (with-open [rdr (io/reader path)]
    (mapv read-string (line-seq rdr))))

(defn- group-of
  "What groups, a volatile map, holds for key; the first time it is
   (create) and key is added to ordered."
  [groups ^ArrayList ordered key create]
  (or (get @groups key)
      (let [group (create)]
        (vswap! groups assoc key group)
        (.add ordered key)
        group)))

(deftype MemoryGroups [groups ordered]
  Groups
  (add-row [_ key row]
    (.add ^ArrayList (group-of groups ordered key #(ArrayList.)) row))
  (group-keys [_] (seq ordered))
  (group-rows [_ key] (get @groups key))
  (delete-groups [_]))

(deftype FileGroups [groups ordered dir]
  Groups
  (add-row [_ key row]
    (append-row (group-of groups ordered key #(str dir (count @groups))) row))
  (group-keys [_] (seq ordered))
  (group-rows [_ key] (some-> (get @groups key) read-rows))
  (delete-groups [_] (u/delete-temp-dir dir)))

(defn make-groups
  [in-memory]
  (if in-memory
    (MemoryGroups. (volatile! {}) (ArrayList.))
    (FileGroups. (volatile! {}) (ArrayList.) (u/make-temp-dir))))

(defn group-key
  "The key of row: for each [func index] of key-columns the cell at index,
   passed through func unless that is nil. NaN, which does not equal
   itself, becomes ::nan."
  [row key-columns]
  (mapv (fn [[func index]]
          (let [cell (nth row index)
                value (if func (func cell) cell)]
            (if (and (float? value) (Double/isNaN (double value))) ::nan value)))
        key-columns))

(defn key-values
  "The values in a key made by group-key."
  [key]
  (mapv #(if (= ::nan %) Double/NaN %) key))
