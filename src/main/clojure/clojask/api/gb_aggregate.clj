(ns clojask.api.gb-aggregate
  "Aggregation functions for group-by: each takes a group's values."
  (:require [clojask.api.aggregate :as agg])
  (:refer-clojure :exclude [max min count]))

;; single row aggregation functions

(defn max
  [list]
  (reduce agg/max list))

(defn min
  [list]
  (reduce agg/min list))

(defn sum
  [list]
  (reduce + list))

(defn count
  [list]
  (reduce (fn [n _] (inc n)) 0 list))

(defn mean
  [list]
  (if-let [values (seq list)]
    (loop [sum (+ (first values))
           n 1
           values (next values)]
      (if values
        (recur (+ sum (first values)) (inc n) (next values))
        (double (/ sum n))))
    0))

(defn mode
  [list]
  (let [freqs (frequencies list)
        occurrences (clojure.core/group-by val freqs)
        modes (last (sort occurrences))
        modes (->> modes
                   val
                   (map key)
                   sort)]
    modes))

(defn median
  [list]
  (let [sorted (sort list)
        cnt (count sorted)
        halfway (quot cnt 2)]
    (if (odd? cnt)
      (double (nth sorted halfway))
      (let [bottom (dec halfway)
            bottom-val (nth sorted bottom)
            top-val (nth sorted halfway)]
        (mean [bottom-val top-val])))))

(defn sd
  [list]
  (let [avg (mean list)
        squares (for [x list]
                  (let [x-avg (- x avg)]
                    (* x-avg x-avg)))
        total (count list)]
    (if (= 1 total)
      0.0
      (-> (/ (apply + squares)
             (- total 1))
          (Math/sqrt)))))

(defn skew
  "Pearson's second skewness coefficient, 3 (mean - median) / sd. NaN when
   all values are equal (sd is zero, or only rounding noise for doubles),
   for example in a group of one row."
  [list]
  (let [mean (mean list)
        median (median list)
        sd (sd list)]
    (if (or (zero? sd) (apply = list))
      Double/NaN
      (* 3 (/ (- mean median) sd)))))

;; A group-by with only these functions keeps no rows, just what each function
;; has to know about a group so far: (:first f) of the group's first value,
;; then (:step f) of that and every further value, and at the end (:result f).
;; The result is that of the function itself.
(def running
  {max {:first identity :step agg/max :result identity}
   min {:first identity :step agg/min :result identity}
   sum {:first identity :step + :result identity}
   count {:first (constantly 1) :step (fn [n _] (inc n)) :result identity}
   mean {:first (fn [x] [(+ x) 1])
         :step (fn [[sum n] x] [(+ sum x) (inc n)])
         :result (fn [[sum n]] (double (/ sum n)))}})

;; multi-row aggregation functions

(defn smallest3
  "return the smallest 3 entries"
  [list]
  (reduce agg/smallest3 agg/start list))

(defn smallestk
  "return the smallest k entries (the performance is better with smaller k)"
  [list k]
  (reduce (fn [a b] (agg/smallestk a b k)) agg/start list))

(defn largest3
  "return the largest 3 entries"
  [list]
  (reduce agg/largest3 agg/start list))

(defn largestk
  "return the largest k entries (the performance is better with smaller k)"
  [list k]
  (reduce (fn [a b] (agg/largestk a b k)) agg/start list))
