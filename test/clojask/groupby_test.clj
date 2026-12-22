(ns groupby-test
  "The rows of a group-by or join on disk, whether they still fit in memory
   or were written to the temporary file in many chunks."
  (:require [clojure.test :refer :all]
            [clojure.java.io :as io]
            [clojask.dataframe :as ck]
            [clojask.engine :as engine]
            [clojask.groupby :as groupby]
            [clojask.utils :as u])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def ^:private rows
  "[key row] pairs of a few groups, with cells that are hard to write to a
   file of lines."
  (vec (for [i (range 500)]
         [[(mod (* i i) 13) (when (odd? i) "é")]
          [i nil (str "line\nbreak \"" i "\" 香港 \r") (/ i 4.0) ""]])))

(defn- filled
  [groups]
  (doseq [[key row] rows]
    (groupby/add-row groups key row))
  groups)

(defn- contents
  [groups]
  (mapv (fn [key] [key (vec (groupby/group-rows groups key))]) (groupby/group-keys groups)))

(deftest groups-on-disk-equal-groups-in-memory
  (let [want (contents (filled (groupby/make-groups true)))]
    (doseq [limit [0 1000 1000000]]
      (testing (str "at most " limit " characters pending")
        (with-redefs [groupby/max-pending limit]
          (let [groups (filled (groupby/make-groups false))]
            (try
              (is (= want (contents groups)))
              (is (nil? (groupby/group-rows groups ["no such key"])))
              (is (every? #(= want %) (doall (pmap (fn [_] (contents groups)) (range 8))))
                  "several threads can read at once")
              (finally
                (groupby/delete-groups groups)))))))))

(deftest groupby-into-a-directory
  (testing "the files that clojure-backtesting's clojask-script reads"
    (doseq [limit [0 1000000]]
      (with-redefs [groupby/max-pending limit]
        (let [dir (str (Files/createTempDirectory "clojask-groups" (make-array FileAttribute 0)) "/")
              df (ck/dataframe (fn [] [["date" "id"] ["d1" "a"] ["d2" "b"] ["d1" "c"]]))]
          (try
            (ck/group-by df "date")
            (is (= "success"
                   (engine/start-groupby 2 1 df dir (.getGroupbyKeys (:row-info df)) [0 1] false)))
            (is (= {(u/encode-str "[\"d1\"]") "[\"d1\" \"a\"]\n[\"d1\" \"c\"]\n"
                    (u/encode-str "[\"d2\"]") "[\"d2\" \"b\"]\n"}
                   (into {} (map (juxt #(.getName %) slurp)) (.listFiles (io/file dir)))))
            (finally
              (u/delete-temp-dir dir))))))))
