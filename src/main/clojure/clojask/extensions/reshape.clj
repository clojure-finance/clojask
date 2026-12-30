(ns clojask.extensions.reshape
  "Reshape a clojask dataframe between wide and long layouts."
  (:require [clojask.api.gb-aggregate :as gb]
            [clojask.dataframe :as ck]))

(defn melt
  "Reshape the clojask dataframe from wide to long: every row becomes one
   row per measure column, holding the id columns, the measure's name and
   its value. :num-worker is the number of worker threads, 1 if not given."
  [df output-dir id measure & {:keys [measure-name value-name num-worker] :or {measure-name "measure" value-name "value" num-worker 1}}]
  (let [id-count (count id)
        mea-count (count measure)
        func (fn [x] (map concat (repeat (take id-count x)) (map vector measure (take-last mea-count x))))]
    (ck/compute df num-worker output-dir :select (concat id measure) :melt func :header (concat id [measure-name value-name]))))

(defn dcast
  "Reshape the clojask dataframe from long to wide: the rows that share the
   id columns collapse into one row with a column per entry of vals, filled
   from value-name where measure-name matches; missing entries are empty.
   The operations are appended to df itself. No rows are kept, only the ids
   and their entries so far. :num-worker is the number of worker threads, 8
   if not given."
  [df output-dir id measure-name value-name vals & {:keys [vals-name num-worker] :or {vals-name vals num-worker 8}}]
  (assert (= [] (.getGroupbyKeys (:row-info df))) "dcast is not applicable to a dataframe that is already grouped")
  (assert (= (count vals) (count vals-name)) "vals-name must have one name per entry of vals")
  (ck/operate df vector [measure-name value-name] "dcast1014")
  (ck/group-by df id)
  (doseq [[i v] (map-indexed vector vals)]
    ;; the first value of the group whose measure is v
    (let [value-of (fn [[m value]] (when (= m v) value))]
      (ck/aggregate df
                    (gb/running-aggregate {:first value-of
                                           :step (fn [found pair] (or found (value-of pair)))
                                           :result #(or % "")})
                    "dcast1014"
                    (str "dcast1014_" i))))
  (ck/compute df num-worker output-dir :header (concat id vals-name)))
