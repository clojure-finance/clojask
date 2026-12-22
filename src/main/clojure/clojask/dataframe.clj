(ns clojask.dataframe
  "The public API: make a dataframe, add lazy operations to it, compute it."
  (:require clojask-io.core
            [clojask-io.input :refer [read-file read-excel]]
            [clojask-io.output :as output]
            [clojask.classes.ColInfo]
            [clojask.classes.RowInfo]
            [clojask.classes.DataFrame]
            [clojask.classes.JoinedDataFrame]
            [clojask.utils :as u]
            [clojure.pprint :as pprint]
            [clojure.string :as str]
            [clojure.java.io :as io])
  (:import [clojask.classes.ColInfo ColInfo]
           [clojask.classes.RowInfo RowInfo]
           [clojask.classes.DataFrame DataFrame]
           [clojask.classes.JoinedDataFrame JoinedDataFrame]
           [com.clojask.exception TypeException OperationException])
  (:refer-clojure :exclude [filter group-by sort]))

;; debug APIs

(defn enable-debug
  []
  (reset! clojask.classes.DataFrame/debug true)
  (println "Debug mode is on."))

(defn disable-debug
  []
  (reset! clojask.classes.DataFrame/debug false)
  (println "Debug mode is off."))

;; public APIs of the dataframe

(defn preview
  [dataframe sample-size return-size & {:keys [format] :or {format false}}]
  (.preview dataframe sample-size return-size format))

(defn get-col-names
  "Get the names for the columns in sequence"
  [this]
  (vec (.getColNames this)))

(defn print-df
  [dataframe & [sample-size return-size]]
  (assert (or (= (type dataframe) clojask.classes.DataFrame.DataFrame) (= (type dataframe) clojask.classes.JoinedDataFrame.JoinedDataFrame)) "Please input a clojask dataframe.")
  (if (= (type dataframe) clojask.classes.DataFrame.DataFrame)
    (let [data (.preview dataframe (or sample-size 1000) (+ 1 (or return-size 10)) false)
          tmp (first data)
          key (keys tmp)
          types (zipmap key (map u/get-type-string-vec (map #(for [row data] (get row %)) key)))
          omit (zipmap key (repeat "..."))
          ;; preview fetched one row more than is shown, to know whether to print "..."
          data (if (> (count data) (or return-size 10))
                 (conj (vec (take (or return-size 10) data)) omit)
                 (vec data))
          data (into [types] data)
          header (.getColNames dataframe)]
      (pprint/print-table header data))
    (do
      (let [data (.preview dataframe (or sample-size 1000) (inc (or return-size 10)) false)
            key (keys (first data))
            types (zipmap key (map u/get-type-string-vec (map #(for [row data] (get row %)) key)))
            omit (zipmap key (repeat "..."))
            header (.getColNames dataframe)
            types (conj [types] omit)
            ]
        (pprint/print-table header types))
      (println "The content of joined dataframe is not available for preview."))))

(defn- generate-col
  "Generate column names if there are none"
  [col-count]
  (vec (map #(str "Col_" %) (range 1 (+ col-count 1)))))

(defn dataframe
  "A dataframe over path: the path of a dataset file, or a function that
   returns the rows, either as a sequence or as a map like clojask-io's
   read-file (:clojask-io true, :data, and optionally :path, :paths, :size,
   :output and :close)."
  [path & {:keys [if-header] :or {if-header true}}]
  (try
    (let [source (if (fn? path) path (fn [] (read-file path :stat true :output true)))
          open (fn []
                 (let [res (source)]
                   (if (:clojask-io res) res {:data res})))
          ;; opened once for the header row, :path, :size and :output, then closed
          probe (open)
          first-row (doall (first (:data probe)))
          col-names (u/check-duplicate-col (if if-header first-row (generate-col (count first-row))))
          col-info (ColInfo. [] {} {} {} {} {} nil {})
          ;; {:data rows :close f}, so that a consumer that stops early, such
          ;; as preview, can close the reader it abandons
          func (fn []
                 (let [{:keys [data close]} (open)]
                   {:data (if if-header (rest data) data) :close close}))
          output-func (or (:output probe) (output/get-output-func "csv"))
          path (if (fn? path) (:path probe) path)]
      (.init col-info col-names)
      (when-let [close (:close probe)] (close))
      (DataFrame. path (or (:paths probe) (when path [path])) func 300 col-info (RowInfo. [] [] [] [] {})
                  (:size probe) (atom output-func) if-header))
    (catch Exception e
      (throw (TypeException. (str "Error in initializing the dataframe. (original error: " (u/error-text e) ")") e)))))

(defn filter
  [this cols predicate]
  (let [result (.filter this cols predicate)]
    (.errorPredetect this "invalid arguments passed to filter function")
    result))

(defn operate
  ([this operation colName]
  (let [result (.operate this operation colName)]
    (.errorPredetect this "this function cannot be appended into the current pipeline")
    result))
  ([this operation colName newCol]
  (let [result (.operate this operation colName newCol)]
    (.errorPredetect this "this function cannot be appended into the current pipeline")
    result)))

(defn group-by
  [this key]
  (let [result (.groupby this key)]
    (.errorPredetect this "invalid arguments passed to groupby function")
    result))

(defn aggregate
  [this func old-key & [new-key]]
  (let [old-key (if (coll? old-key)
                  old-key
                  [old-key])
        new-key (if (coll? new-key) ;; to do
                  new-key
                  (if (not= new-key nil)
                    [new-key]
                    (let [func-str (str func)
                          bgn-idx (+ (str/index-of func-str "$") 1)
                          end-idx (str/index-of func-str "@" bgn-idx)
                          col-func-str (subs func-str bgn-idx end-idx)]
                          (mapv (fn [_] (str col-func-str "(" _ ")")) old-key))
                    ))]
    (cond (not= (count old-key) (count new-key))
          (throw (TypeException. "The number of new keys should equal the number of columns to aggregate.")))
    (let [result (.aggregate this func old-key new-key)]
      (.errorPredetect this "invalid arguments passed to aggregate function")
      result)))

(defn set-type
  [this col type]
  (let [result (.setType this type col)]
    (.errorPredetect this "invalid arguments passed to set-type function")
  result))

(defn set-parser
  [this col parser]
  (let [result (.setParser this parser col)]
    (.errorPredetect this "invalid arguments passed to set-parser function")
    result))

(defn set-formatter
  [this col formatter]
  (let [result (.addFormatter this formatter col)]
    (.errorPredetect this "invalid arguments passed to set-formatter function")
    result))

(defn rename-col
  [this old-col new-col]
  (let [result (.renameCol this old-col new-col)]
    (.errorPredetect this "invalid arguments passed to rename-col function")
  result))

(defn- join-args
  "Check the arguments that every join takes. Returns a and b without
   group-by and aggregations, and a-keys and b-keys as
   [function column-index] pairs."
  [a b a-keys b-keys col-prefix]
  (when-not (and (instance? DataFrame a) (instance? DataFrame b))
    (throw (TypeException. "First two arguments should be Clojask dataframes.")))
  (let [indexed (fn [df keys]
                  (mapv (fn [[func col]] [func (get (.getKeyIndex (:col-info df)) col)])
                        (u/proc-groupby-key keys)))
        a-keys (indexed a a-keys)
        b-keys (indexed b b-keys)
        grouped? (fn [df] (or (not= (.getAggreFunc (:row-info df)) []) (not= (.getGroupbyKeys (:row-info df)) [])))
        ungrouped (fn [df] (if (grouped? df)
                             (assoc df :row-info (RowInfo. (.getFilters (:row-info df)) [] [] [] {}))
                             df))]
    (when-not (= (count a-keys) (count b-keys))
      (throw (TypeException. "The length of left keys and right keys should be equal.")))
    (when-not (= (count col-prefix) 2)
      (throw (TypeException. "The length of col-prefix should be equal to 2.")))
    (when (some nil? (map second (concat a-keys b-keys)))
      (throw (TypeException. "Input includes non-existent column name(s).")))
    (when (some grouped? [a b])
      (println "The groupby and aggregation operations of the dataframes will be ignored."))
    [(ungrouped a) (ungrouped b) a-keys b-keys]))

(defn- symmetric-join
  "An inner (type 1) or outer (type 3) join, which groups the smaller
   dataframe: record b. swapped says that this is the caller's first."
  [type a b a-keys b-keys col-prefix]
  (let [[a b a-keys b-keys] (join-args a b a-keys b-keys col-prefix)
        output (atom (.getOutput a))]
    (if (>= (compare (:size a) (:size b)) 0)
      (JoinedDataFrame. a b a-keys b-keys nil nil type nil col-prefix false output)
      (JoinedDataFrame. b a b-keys a-keys nil nil type nil (vec (reverse col-prefix)) true output))))

(defn- rolling-join
  "A forward (type 4) or backward (type 5) rolling join."
  [type a b a-keys b-keys a-roll b-roll col-prefix limit]
  (when-not (and (string? a-roll) (string? b-roll))
    (throw (TypeException. "Rolling keys should be strings")))
  (let [[a b a-keys b-keys] (join-args a b a-keys b-keys col-prefix)
        a-roll (get (.getKeyIndex (:col-info a)) a-roll)
        b-roll (get (.getKeyIndex (:col-info b)) b-roll)]
    (when-not (and a-roll b-roll)
      (throw (TypeException. "Rolling keys include non-existent column name(s).")))
    (JoinedDataFrame. a b a-keys b-keys a-roll b-roll type limit col-prefix false (atom (.getOutput a)))))

(defn inner-join
  [a b a-keys b-keys & {:keys [col-prefix] :or {col-prefix ["1" "2"]}}]
  (symmetric-join 1 a b a-keys b-keys col-prefix))

(defn left-join
  [a b a-keys b-keys & {:keys [col-prefix] :or {col-prefix ["1" "2"]}}]
  (let [[a b a-keys b-keys] (join-args a b a-keys b-keys col-prefix)]
    (JoinedDataFrame. a b a-keys b-keys nil nil 2 nil col-prefix false (atom (.getOutput a)))))

(defn right-join
  "A left join of b with a: b's rows in order, b's columns first."
  [a b a-keys b-keys & {:keys [col-prefix] :or {col-prefix ["1" "2"]}}]
  (let [[a b a-keys b-keys] (join-args a b a-keys b-keys col-prefix)]
    (JoinedDataFrame. b a b-keys a-keys nil nil 2 nil (vec (reverse col-prefix)) false (atom (.getOutput a)))))

(defn outer-join
  [a b a-keys b-keys & {:keys [col-prefix] :or {col-prefix ["1" "2"]}}]
  (symmetric-join 3 a b a-keys b-keys col-prefix))

(defn rolling-join-forward
  [a b a-keys b-keys a-roll b-roll & {:keys [col-prefix limit] :or {col-prefix ["1" "2"] limit nil}}]
  (rolling-join 4 a b a-keys b-keys a-roll b-roll col-prefix limit))

(defn rolling-join-backward
  [a b a-keys b-keys a-roll b-roll & {:keys [col-prefix limit] :or {col-prefix ["1" "2"] limit nil}}]
  (rolling-join 5 a b a-keys b-keys a-roll b-roll col-prefix limit))

(defn compute
  [this num-worker output-dir & {:keys [exception order output select exclude melt header in-memory] :or {exception false order false output nil select nil exclude nil melt vector header true in-memory false}}]
  (assert (or (nil? select) (nil? exclude)) "Can only specify either of select or exclude")
  (cond (not (integer? num-worker))
        (throw (TypeException. "Number of workers should be an integer.")))
  (cond (< num-worker 1)
        (throw (OperationException. "Number of workers should be at least 1.")))
  (cond (> num-worker 8)
        (throw (OperationException. "Max number of worker nodes is 8.")))
  (cond (not (or (nil? output-dir) (string? output-dir)))
        (throw (TypeException. "Output path should be a string, or nil for none.")))
  ;; check if output-dir clashes with input file path
  (.checkInputPathClash this output-dir)
  ;; check which type of dataframe this is
  (let [exclude (if (coll? exclude) exclude [exclude])
        select (if select select (if (not= [nil] exclude) (doall (remove (fn [item] (.contains exclude item)) (.getColNames this))) nil))
        ;; :header is true (the dataframe's own column names), false (no
        ;; header row) or a collection of names that replaces them.
        custom-header (when (coll? header) header)
        header (if custom-header false header)
        ret (atom (transient []))
        output-format (when output-dir (clojask-io.core/infer-format output-dir))
        ;; Excel output is collected in memory and written with write-excel
        ;; at the end; a custom :output function still gets a file writer
        excel-path (when (and output-dir (nil? output) (clojask-io.core/is-excel output-dir)) output-dir)
        output-func (if (and output-dir (not excel-path))
                      ;; every dataframe has an initial output function
                      (if (and (= (type this) clojask.classes.DataFrame.DataFrame) (.getPath this) (= output-format (clojask-io.core/infer-format (.getPath this))))
                        (or output (.getOutput this))
                        (or output (output/get-output-func output-format)))
                      (fn [wtr seq] (doseq [row seq] (reset! ret (conj! (deref ret) row)))))
        ;; all validation must pass before init-file deletes the output file
        _ (assert (not= select []) "Must select at least 1 column")
        _ (assert (or (= melt vector) (and (= (type this) clojask.classes.DataFrame.DataFrame) (= (.getGroupbyKeys (:row-info this)) []) (= (.getAggreFunc (:row-info this)) []))) "melt is not applicable to this dataframe")
        _ (when select
            (let [known (set (.getColNames this))
                  missing (vec (remove known (if (coll? select) select [select])))]
              (when (not= missing [])
                (throw (TypeException. (str "Selected columns do not exist: " (str/join ", " missing) ". get-col-names lists the valid names."))))))
        _ (when (and excel-path (not= output-format "xlsx"))
            (throw (TypeException. (str "Excel output is written as .xlsx only, so " output-dir " cannot be written. Use a .xlsx path."))))
        _ (u/init-file output-dir)
        output-dir (if excel-path ".clojask/tmp.csv" (or output-dir ".clojask/tmp.csv"))] ;; fake one 
    (when custom-header
      (with-open [wrtr (io/writer output-dir)]
        (output-func wrtr [custom-header])))
    (if (= (type this) clojask.classes.DataFrame.DataFrame)
      (if (and (= (.getGroupbyKeys (:row-info this)) []) (= (.getAggreFunc (:row-info this)) []))
        (do ;; simple compute
          (.compute this num-worker output-dir exception order select melt header output-func)
          ) ;; return output dataframe
        (if (not= (.getGroupbyKeys (:row-info this)) [])
          (do ;; groupby-aggre
            (.computeGroupAggre this num-worker output-dir exception select header output-func in-memory))
          (do ;; aggre
            (.computeAggre this num-worker output-dir exception select header output-func))))
      (if (= (type this) clojask.classes.JoinedDataFrame.JoinedDataFrame)
        (do ;; join
          (.compute this num-worker output-dir exception order select header output-func in-memory)
          )
        (throw (TypeException. "Must compute on a clojask dataframe or joined dataframe"))))
    (cond
      excel-path
      (do (output/write-excel excel-path "Sheet1" (persistent! (deref ret)))
          (dataframe (fn [] (read-excel excel-path "Sheet1" :stat true)) :if-header (boolean (or custom-header header))))
      (not= output-dir ".clojask/tmp.csv")
      (dataframe output-dir :if-header (boolean (or custom-header header)))
      :else
      (persistent! (deref ret)))))

(defn select-col
  "Keep only the columns in col-to-keep, in their current order."
  [this col-to-keep]
  (let [col-to-keep (if (coll? col-to-keep) col-to-keep [col-to-keep])
        names (.getColNames this)]
    (cond (not= [] (remove (set names) col-to-keep))
          (throw (TypeException. "Input includes non-existent column name(s).")))
    (let [result (.delCol this (vec (remove (set col-to-keep) names)))]
      (.errorPredetect this "invalid arguments passed to select-col function")
      result)))

(defn delete-col
  [this col-to-del]
  (let [result (.delCol this col-to-del)]
    (.errorPredetect this "invalid arguments passed to delete-col function")
    result))

(defn reorder-col
  [this new-col-order]
  (let [result (.reorderCol this new-col-order)]
    (.errorPredetect this "invalid arguments passed to reorder-col function")
    result))

(defn sort
  [this list output-dir]
  (.checkInputPathClash this output-dir)
  (.sort this list output-dir))
