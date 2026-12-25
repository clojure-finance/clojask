(ns clojask.classes.JoinedDataFrame
  "Two dataframes and how to join them; compute does the work."
  (:require [clojure.set :as set]
            [clojask.classes.ColInfo]
            [clojask.classes.RowInfo]
            [clojask.classes.DataFrame]
            [clojask.engine :as engine]
            [clojask.groupby :as groupby]
            [clojask.join :as join]
            [clojure.java.io :as io]
            [clojask.utils :as u])
  (:import [clojask.classes.DataFrame GenDFIntf]))

;; ============= Below is the definition for the joineddataframe ================
(definterface JDFIntf
  (compute [^int num-worker ^String output-dir ^boolean exception ^boolean order select ifheader out inmemory]))

(defrecord JoinedDataFrame
           [^clojask.classes.DataFrame.DataFrame a
            ^clojask.classes.DataFrame.DataFrame b
            a-keys
            b-keys
            a-roll
            b-roll
            type
            limit
            prefix
            swapped
            output-func]

  GenDFIntf

  (checkInputPathClash
    [this path]
    (.checkInputPathClash a path)
    (.checkInputPathClash b path))

  (getColNames
    [this]
    (let [a-col-prefix (first prefix)
          b-col-prefix (last prefix)
          a-col-set (.getColNames a)
          b-col-set (.getColNames b)
          a-col-header (mapv #(str a-col-prefix "_" %) a-col-set)
          b-col-header (mapv #(str b-col-prefix "_" %) b-col-set)]
      ;; a swapped join presents the original argument order: record b is
      ;; the caller's first dataframe
      (if swapped
        (concat b-col-header a-col-header)
        (concat a-col-header b-col-header))))

  (getOutput
    [this]
    (deref output-func))

  (printCol
    ;; print column names, called by compute
    [this output-path selected-index out]
    (let [col-set (if (= selected-index [nil]) (.getColNames this) (mapv (vec (.getColNames this)) selected-index))]
      (let [wrtr (if output-path (io/writer output-path) nil)]
        ((or out (.getOutput this)) wrtr [col-set])
        (if output-path (.close wrtr)))))

  (preview
    [this sample-size output-size format]
    (let [data-a (.preview a sample-size output-size format)
          data-b (.preview b sample-size output-size format)
          old-a (.getColNames a)
          old-b (.getColNames b)
          rep-key-a (zipmap old-a (if swapped (take-last (count old-a) (.getColNames this)) (take (count old-a) (.getColNames this))))
          rep-key-b (zipmap old-b (if swapped (take (count old-b) (.getColNames this)) (take-last (count old-b) (.getColNames this))))
          data-a (map #(set/rename-keys % rep-key-a) data-a)
          data-b (map #(set/rename-keys % rep-key-b) data-b)
          data (map (fn [row-a row-b] (merge row-a row-b)) data-a data-b)]
      data))

  JDFIntf

  (compute
    [this ^int num-worker ^String output-dir ^boolean exception ^boolean order select ifheader out inmemory]
    (let [select (if (coll? select) select [select])
          na (count (.getKeyIndex (.col-info a)))
          ;; the internal index of each column in getColNames order: internal
          ;; rows are always record-a columns then record-b columns, and each
          ;; side lists only its output columns (get-col-names)
          a-cols (vec (.getColIndex a))
          b-cols (mapv #(+ na %) (.getColIndex b))
          joined-index (vec (if swapped (concat b-cols a-cols) (concat a-cols b-cols)))
          select (if (= select [nil])
                   (vec (range (count joined-index)))
                   (mapv (fn [key] (.indexOf (.getColNames this) key)) select))
          internal (mapv joined-index select)
          a-index (vec (apply sorted-set (remove (fn [num] (>= num na)) internal)))
          b-index (mapv #(- % na) (apply sorted-set (remove (fn [num] (< num na)) internal)))
          b-index (if b-roll (vec (apply sorted-set (conj b-index b-roll))) b-index)
          ;; from here on the position of the roll column in b-index
          b-roll (if b-roll (.indexOf b-index b-roll) nil)
          a-format (.getFormatter (.col-info a))
          ;; b's rows are cut down to b-index before they are formatted
          b-format (u/formatters-by-position (.getFormatter (.col-info b)) b-index)
          ;; from the internal index of a column to its position in a joined row
          kept (into a-index (map #(+ % na)) b-index)
          write-index (mapv #(.indexOf kept %) internal)
          b-groups (groupby/make-groups inmemory)
          group-b (fn [format] (engine/start-groupby num-worker (:batch-size b) b b-groups b-keys b-index exception :format format))]
      (try
        (if (= ifheader true) (.printCol this output-dir select out))
        (if (= type 3) ;; outer join
          (let [a-groups (groupby/make-groups inmemory)]
            (try
              (engine/start-groupby num-worker (:batch-size a) a a-groups a-keys a-index exception :format true)
              (group-b true)
              (engine/start-outer num-worker a-groups b-groups output-dir (count a-index) (count b-index) write-index out)
              (finally
                (groupby/delete-groups a-groups))))
          (do
            (group-b (nil? b-roll)) ;; a rolling join compares b's values before formatting them
            (engine/start-join num-worker (:batch-size a) a output-dir exception
                               (concat (map second a-keys) (when a-roll [a-roll]) a-index)
                               (join/joined-rows type limit a-keys a-roll a-index a-format b-groups b-roll (count b-index) b-format write-index)
                               out)))
        (finally
          (groupby/delete-groups b-groups))))))
