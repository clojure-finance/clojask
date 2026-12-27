(ns clojask.api.gb-aggregate
  "Aggregation functions for group-by: each takes a group's values. The ones
   that only need a running value (see running and running-aggregate) also
   aggregate a whole dataframe, as those of clojask.api.aggregate do, which
   in turn work in a group-by."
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

(defn running-aggregate
  "An aggregate function of your own that, like those in running, needs only
   a value per group as the rows go by, so a group-by with nothing but such
   functions keeps no rows. The value starts as (first x) of the group's
   first value x, becomes (step value x) with every further one, and the
   aggregate is (result value) at the end; first and result default to
   identity.

   (running-aggregate {:step *}) is the product of a group,
   (running-aggregate {:first (constantly 1) :step (fn [n _] (inc n))}) its
   number of rows. In aggregate, give its column a name: the default is
   fn(column)."
  [{:keys [step] init :first finish :result :or {init identity finish identity} :as runner}]
  (when-not (and (ifn? step) (ifn? init) (ifn? finish))
    (throw (IllegalArgumentException. "running-aggregate needs a map with a function :step, and optionally :first and :result.")))
  (with-meta (fn [values]
               (finish (reduce step (init (first values)) (rest values))))
    {::runner {:first init :step step :result finish}}))

(def ^:private reducers
  "The functions of clojask.api.aggregate, which take the result so far,
   agg/start at first, and the next value, in the form of running."
  (into {}
        (map (fn [f] [f {:first #(f agg/start %) :step f :result identity}]))
        [agg/max agg/min agg/sum agg/count agg/smallest3 agg/largest3]))

(defn made-running?
  "Whether f was made by running-aggregate."
  [f]
  (some? (::runner (meta f))))

(declare smallest3 largest3)

(defn runner
  "What a one-pass group-by needs to know of f, {:first :step :result}, if f
   is in running, was made by running-aggregate or is a given function of
   clojask.api.aggregate; else nil."
  [f]
  (or (running f)
      (::runner (meta f))
      (reducers f)
      (condp identical? f
        smallest3 (reducers agg/smallest3)
        largest3 (reducers agg/largest3)
        nil)))

(defn reducer-runner
  "runner for the aggregate of a whole dataframe, where no rows are kept: a
   function f that has none is taken for a reducer like those of
   clojask.api.aggregate."
  [f]
  (or (runner f)
      {:first #(f agg/start %) :step f :result identity}))

(defn of-values
  "f as a function of all the values of a group: a given function of
   clojask.api.aggregate reduces them, any other function is one already."
  [f]
  (if (reducers f)
    (fn [values] (reduce f agg/start values))
    f))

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
