(ns clojask.classes.DataFrame
  "The clojask lazy dataframe."
  (:require [clojask.classes.ColInfo]
            [clojask.classes.RowInfo]
            [clojure.java.io :as io]
            [clojask.utils :as u]
            [clojask.engine :as engine]
            [clojask.groupby :as groupby]
            [clojask.sort :as sort]
            [clojask.api.gb-aggregate :as gb]
            [clojure.string :as str]
            [clojask.preview :as preview])
  (:import [clojask.classes.ColInfo ColInfo]
           [clojask.classes.RowInfo RowInfo]
           [com.clojask.exception TypeException OperationException])
  (:refer-clojure :exclude [filter group-by sort]))

(def debug (atom false))

(defn- groupby-fn-name
  "The name a group-by function gets in its output column, taken from its
   class: user$rem10 -> rem10, clojure.core$inc -> inc,
   user$eval12$fn__13 -> fn, user$eval12$my_fn__13 -> my-fn."
  [f]
  (-> (.getName (class f))
      (str/split #"\$")
      last
      (str/replace #"__\d+$" "")
      clojure.lang.Compiler/demunge))

(defn- view-names
  "The column names that delete-col, select-col and reorder-col work on.
   They choose the output columns of a plain compute, so they cannot follow
   group-by or aggregate."
  [df fn-name]
  (when (or (not= [] (.getGroupbyKeys (:row-info df))) (not= [] (.getAggreFunc (:row-info df))))
    (throw (OperationException. (str fn-name " cannot follow group-by or aggregate; use compute's :select instead."))))
  (.getColNames df))

(definterface GenDFIntf
  (checkInputPathClash [path] "check if paths clashes with dataframes a/b input path")
  (getColNames [] "get the names of all the columns")
  (preview [sample-size output-size format] "quickly return a vector of maps about the resultant dataframe"))

(definterface DFIntf
  (getPath [] "get input path of dataframe")
  (getFunc [] "get the input lazy function of the dataframe")
  (getOutput [] "get the output function that matches the input's format")
  (operate [operation colName] "operate an operation to column and replace in place")
  (operate [operation colName newCol] "operate an operation to column and add the result as new column")
  (setType [type colName] "types supported: int double string date")
  (setParser [parser col] "add the parser for a col which acts like setType")
  (getColIndex [] "get the indices of the output columns, in order (deleted ones left out)")
  (getAggreColNames [] "get column names if there is aggregate")
  (delCol [col-to-del] "delete one or more columns in the dataframe")
  (reorderCol [new-col-order] "reorder columns in the dataframe")
  (renameCol [old-col new-col] "rename columns in the dataframe")
  (groupby [a] "group the dataframe by the key(s)")
  (aggregate [a c b] "aggregate the group-by result by the function")
  (filter [cols predicate])
  (compute [^int num-worker ^String output-dir ^boolean exception select melt out])
  (computeGroupAggre [^int num-worker ^String output-dir ^boolean exception select out inmemory])
  (computeAggre [^int num-worker ^String output-dir ^boolean exception select out])
  (sort [a b] "sort the dataframe based on columns")
  (addFormatter [a b] "format the column as the last step of the computation")
  (errorPredetect [msg] "try the dataframe on its first 100 rows; if that throws, undo the last change and throw with msg")
  (rollback [] "rollback the history of ColInfo and RowInfo")
  (commit [] "commit the change"))

(defrecord DataFrame
           [^String path ;; nil unless there is one input file
            paths ;; of every input file known, for checkInputPathClash
            func ;; opens the input: {:data rows :close f or nil}
            ^Integer batch-size
            ^ColInfo col-info
            ^RowInfo row-info
            size ;; of the input in bytes, nil if unknown
            output-func
            ^Boolean if-header]

  GenDFIntf

  (checkInputPathClash
    [this path]
    ;; A dataframe read from a function may have no paths, and an in-memory
    ;; compute has no output path; neither can clash.
    (let [same? (fn [input]
                  (try
                    (= (.getCanonicalPath (io/file input))
                       (.getCanonicalPath (io/file path)))
                    (catch Exception _ false)))]
      (when (and path (some same? paths))
        (throw (OperationException. "Output path should be different from input path of dataframe argument.")))))

  (getColNames
    [this]
    (if (and (= 0 (count (.getGroupbyKeys (:row-info this)))) (= 0 (count (.getAggreNewKeys (:row-info this)))))
        ;; not aggregate
      (let [index-key (.getIndexKey (:col-info this))
            index (.getColIndex this)]
        (mapv (fn [i] (get index-key i)) index))
        ;; if aggregate
      (.getAggreColNames this)))

  (preview
    [this sample-size return-size format]
    (cond (not (and (integer? sample-size) (integer? return-size)))
          (throw (TypeException. "Arguments passed to preview must be integers.")))
    (preview/preview this sample-size return-size format))

  (compute
    [this ^int num-worker ^String output-dir ^boolean exception select melt out]
    (let [select (if (coll? select) select [select])
          index (if (= select [nil]) (.getColIndex this) (mapv (.getKeyIndex (:col-info this)) select))]
      (engine/start-compute num-worker batch-size this output-dir exception index melt out)))

  DFIntf

  (getPath
    [this]
    path)

  (getFunc
    [this]
    func)

  (getOutput
    [this]
    output-func)

  (operate
    [this operation colName]
    (.operate col-info operation colName)
    this)

  (operate
    [this operation colNames newCol]
    (cond (not (= java.lang.String (type newCol)))
          (throw (TypeException.  "New column should be a string."))
          (u/is-in newCol this)
          (throw (TypeException. (str "Column " newCol " already exists."))))
    (.operate col-info operation colNames newCol)
    this)

  (groupby
    [this key]
    (let [input (u/proc-groupby-key key)
          keys (map #(nth % 1) input)]
      (cond (not (not= input nil))
            (throw (TypeException. "The group-by keys format is not correct.")))
      (cond (not (= 0 (count (u/are-in keys this))))
            (throw (TypeException. "Input includes non-existent column name(s).")))
      (let [keys (mapv (fn [_] [(first _) (get (.getKeyIndex col-info) (nth _ 1))]) input)]
        (.groupby row-info keys)
        this)))

  (aggregate
    [this func old-key new-key]
    (cond (not (= 0 (count (u/are-in old-key this))))
          (throw (TypeException. "Input includes non-existent column name(s).")))
    (cond (not (= 0 (count (u/are-out new-key this))))
          (throw (TypeException. "New keys should not be existing column names."))
          (some #(< 1 %) (vals (frequencies (concat new-key (.getAggreNewKeys row-info)))))
          (throw (TypeException. (str "Each aggregation needs a new key of its own, but some of these are taken: " (str/join ", " new-key) "."))))
    (let [old-key (mapv (fn [_] (get (.getKeyIndex col-info) _)) old-key)]
      (.aggregate row-info func old-key new-key)
      this))

  (filter
    [this cols predicate]
    (let [cols (if (coll? cols)
                 cols
                 (vector cols))
          indices (map (fn [_] (get (.getKeyIndex (:col-info this)) _)) cols)]
      (cond (not= [] (u/are-in cols this))
            (throw (TypeException. "Input includes non-existent column name(s)."))
            ;; the first entry of a column's description is the input cells it is made from
            (not-every? #(= [%] (first (get (.getDesc col-info) %))) indices)
            (throw (OperationException. "A filter can only use columns of the input, not calculated ones; put the calculation into the predicate.")))
      (.filter row-info indices predicate)
      this))

  (getColIndex
    [this]
    (.getView (:col-info this)))

  (getAggreColNames  ;; called by getColNames and preview
    [this]
    (let [index-key (.getIndexKey (.col-info this))
          groupby-keys (.getGroupbyKeys (:row-info this))
          groupby-keys-value (vec (map #(if (nth % 0)
                                          (str (groupby-fn-name (nth % 0)) "(" (index-key (nth % 1)) ")")
                                          (index-key (nth % 1))) groupby-keys))
          aggre-new-keys (.getAggreNewKeys (:row-info this))]
      (concat groupby-keys-value aggre-new-keys)))

  ;; delCol and reorderCol only change which columns compute writes and in
  ;; which order; operations, filters and types stay on their columns.
  (delCol
    [this col-to-del]
    (let [names (view-names this "delete-col")
          col-to-del (if (coll? col-to-del) col-to-del [col-to-del])
          kept (vec (remove (set col-to-del) names))]
      (cond (not= [] (remove (set names) col-to-del))
            (throw (TypeException. "Input includes non-existent column name(s)."))
            (= [] kept)
            (throw (OperationException. "Cannot delete every column.")))
      (.setView col-info (mapv (.getKeyIndex col-info) kept))
      this))

  (reorderCol
    [this new-col-order]
    (let [names (view-names this "reorder-col")]
      (cond (not (and (coll? new-col-order)
                      (= (count names) (count new-col-order))
                      (= (set names) (set new-col-order))))
            (throw (TypeException. "reorder-col needs every column exactly once; get-col-names lists them.")))
      (.setView col-info (mapv (.getKeyIndex col-info) new-col-order))
      this))

  (renameCol
    [this old-col new-col]
    (cond (not (u/is-in old-col this))
          (throw (TypeException. "Input includes non-existent column name(s)."))
          (and (not= old-col new-col)
               (or (u/is-in new-col this) (some #{new-col} (.getAggreNewKeys row-info))))
          (throw (TypeException. (str "Column " new-col " already exists."))))
    (.renameColInfo (.col-info this) old-col new-col)
    this)

  (setType
    [this type colName]
    (cond (not (u/is-in colName this))
          (throw (TypeException. "Input includes non-existent column name(s)."))
          (not (string? type))
          (throw (TypeException. "Type should be a string.")))
    (let [base (subs type 0 (or (str/index-of type ":") (count type)))
          oprs (get u/type-operation-map base)]
      (when (nil? oprs)
        (throw (TypeException. (str "No such type: " type ". Supported types are "
                                    (str/join ", " (clojure.core/sort (keys u/type-operation-map)))
                                    ". You could instead write your parsing function with set-parser."))))
      ;; One ColInfo change, so a failed errorPredetect rolls back both.
      (let [pattern (when-let [i (str/index-of type ":")] (subs type (inc i)))
            [parser formatter] (oprs pattern)]
        (.setTypeFormatter col-info parser formatter colName))
      this))

  (setParser
    [this parser colName]
    (cond (not (u/is-in colName this))
          (throw (TypeException. "Input includes non-existent column name(s).")))
    (.setType col-info parser colName)
    this)

  (addFormatter
    [this format col]
    (cond (not (u/is-in col this))
          (throw (TypeException. "Input includes non-existent column name(s).")))
    (.setFormatter col-info format col)
    this)

  (computeAggre
    [this ^int num-worker ^String output-dir ^boolean exception select out]
    (let [aggre-keys (.getAggreFunc row-info)
          select (if (coll? select) select [select])
          select (if (= select [nil])
                   (vec (range (count aggre-keys)))
                   (mapv (fn [key] (.indexOf (.getColNames this) key)) select))
          ;; the selected aggregates, each computed once
          used (vec (distinct select))
          aggre-func (u/gets aggre-keys used)
          ;; the columns that they need
          index (into [] (comp (map second) (distinct)) aggre-func)
          aggre-func (mapv (fn [[func i]] [func (.indexOf index i)]) aggre-func)]
      (engine/start-aggre-only num-worker batch-size this output-dir exception aggre-func index
                               (mapv #(.indexOf used %) select) out)))

  (computeGroupAggre
    [this ^int num-worker ^String output-dir ^boolean exception select out inmemory]
    (let [groupby-keys (.getGroupbyKeys row-info)
          aggre-keys (.getAggreFunc row-info)
          key-count (count groupby-keys)
          select (if (coll? select) select [select])
          select (if (= select [nil])
                   (vec (range (+ key-count (count aggre-keys))))
                   (mapv (fn [key] (.indexOf (.getColNames this) key)) select))
          ;; the selected aggregates, which follow the keys in a result row
          data-index (into [] (comp (remove #(< % key-count)) (distinct)) select)
          index (mapv #(if (< % key-count) % (+ key-count (.indexOf data-index %))) select)
          running-func (mapv #(nth aggre-keys (- % key-count)) data-index)
          ;; the columns to keep in the groups
          groupby-index (vec (into (sorted-set) (map second) running-func))
          aggre-func (mapv (fn [[func i]] [func (.indexOf groupby-index i)]) running-func)
          formatter (u/formatters-by-position (.getFormatter col-info) groupby-index)
          distinct-only #(when (= aggre-keys [])
                           (println (str "Since the dataframe is only grouped by but not aggregated, the result will be the same as to choose the distinct values of "
                                         "the groupby keys.")))]
      (if (every? gb/running (map first running-func))
        ;; nothing but running values to keep per group
        (do (distinct-only)
            (engine/start-running-aggre num-worker batch-size this output-dir exception groupby-keys running-func index out))
        (let [groups (groupby/make-groups inmemory)]
          (try
            (engine/start-groupby num-worker batch-size this groups groupby-keys groupby-index exception)
            (distinct-only)
            (engine/start-aggre num-worker this groups output-dir aggre-func index formatter out)
            (finally
              (groupby/delete-groups groups)))))))

  (sort
    [this list output-dir]
    (cond (not (and (not (empty? list)) (loop [list list key false]
                                          (if (and (not key) (= list '()))
                                            true
                                            (let [_ (first list)
                                                  res (rest list)]
                                              (if key
                                                (if (and (contains? (.getKeyIndex col-info) _) (= (type _) java.lang.String))
                                                  (recur res false)
                                                  false)
                                                (if (or (= _ "+") (= _ "-"))
                                                  (recur res true)
                                                  false)))))))
          (throw (TypeException. "The order list is not in the correct format.")))
    (when (nil? path)
      (throw (OperationException. "sort works on the input file, so the dataframe must be read from one.")))
    (u/prepare-temp-root)
    (let [;; a and b are two rows
          clojask-compare
          (fn [a b]
            (loop [list list key false sign +]
              (if (= list '())
                0
                (let [_ (first list)
                      res (rest list)]
                  (if key
                    (let [tmp (compare (u/get-key a (.getType col-info) (.getKeyIndex col-info) _) (u/get-key b (.getType col-info) (.getKeyIndex col-info) _))]
                      (if (not= tmp 0)
                        (sign tmp)
                        (recur res false nil)))
                    (if (= _ "+")
                      (recur res true +)
                      (recur res true -)))))))]
      (u/replace-file output-dir #(sort/use-external-sort path % clojask-compare if-header))))

  (errorPredetect
    [this msg]
    (if (= (deref debug) false)
      (try
        (.preview this 100 100 false)
        (catch Exception e
          (do
            (.rollback this)
            (throw (OperationException. (str msg " (original error: " (u/error-text e) ")") e))))))
    (.commit this))

  (rollback
    [this]
    (.rollback col-info)
    (.rollback row-info))

  (commit
    [this]
    (.commit col-info)
    (.commit row-info))

  Object)
