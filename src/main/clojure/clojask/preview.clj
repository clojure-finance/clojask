(ns clojask.preview
  "The first rows of what compute would return, as maps, from a sample."
  (:require [clojask.api.gb-aggregate :as gb]
            [clojask.groupby :as groupby]
            [clojask.utils :refer [calculated-columns eval-res filter-check]]))

(defn- as-coll
  [result]
  (if (coll? result) result [result]))

(defn- to-rows
  "The rows of a table given as columns."
  [columns]
  (when-not (apply = (map count columns))
    (throw (Exception. "aggregation result is not of the same length")))
  (apply map vector columns))

(defn- aggregate-rows
  "The result rows of aggregating all of rows. format-cell takes a value and
   its column index."
  [rows aggre-funcs format-cell]
  (to-rows (for [[func i] aggre-funcs]
             (let [{init :first :keys [step result]} (gb/reducer-runner func)]
               (if-let [values (seq (map #(nth % i) rows))]
                 (map #(format-cell % i) (as-coll (result (reduce step (init (first values)) (rest values)))))
                 [nil])))))

(defn- aggregate-groups
  "The result rows of aggregating each group of rows, in the order of the
   groups' first rows."
  [rows groupby-keys aggre-funcs format-cell]
  (let [groups (groupby/make-groups true)]
    (doseq [row rows]
      (groupby/add-row groups (groupby/group-key row groupby-keys) row))
    (mapcat (fn [key]
              (let [group (groupby/group-rows groups key)
                    key-cells (mapv format-cell (groupby/key-values key) (map second groupby-keys))]
                (if (= [] aggre-funcs)
                  [key-cells]
                  (map #(into key-cells %)
                       (to-rows (for [[func i] aggre-funcs]
                                  (map #(format-cell % i) (as-coll ((gb/of-values func) (mapv #(nth % i) group))))))))))
            (groupby/group-keys groups))))

(defn preview
  "At most return-size result rows, from the first sample-size rows of the
   input."
  [{:keys [col-info row-info] :as dataframe} sample-size return-size formatting]
  (let [operations (.getDesc col-info)
        types (.getType col-info)
        formatters (.getFormatter col-info)
        filters (.getFilters row-info)
        groupby-keys (.getGroupbyKeys row-info)
        aggre-funcs (.getAggreFunc row-info)
        plain? (= [] groupby-keys aggre-funcs)
        ;; group-by and aggregate address columns by index, so they get every column
        index (if plain? (.getColIndex dataframe) (range (count (.getKeyIndex col-info))))
        calculated (calculated-columns operations)
        evaluated (comp (take sample-size)
                        (filter (fn [row] (filter-check filters types row calculated #(eval-res row types operations %))))
                        (map (fn [row] (mapv #(eval-res row types operations %) index))))
        format-cell (fn [value i]
                      (if-let [formatter (when formatting (get formatters i))]
                        (formatter value)
                        value))
        {:keys [data close]} ((.getFunc dataframe))
        ;; data is usually not read to its end, so its reader has to be closed
        rows (try
               (into [] (if plain? (comp evaluated (take return-size)) evaluated) data)
               (finally (when close (close))))
        result (cond
                 plain? (map #(mapv format-cell % index) rows)
                 (= [] groupby-keys) (aggregate-rows rows aggre-funcs format-cell)
                 :else (aggregate-groups rows groupby-keys aggre-funcs format-cell))
        names (.getColNames dataframe)]
    (mapv #(zipmap names %) (take return-size result))))
