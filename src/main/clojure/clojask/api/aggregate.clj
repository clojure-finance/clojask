(ns clojask.api.aggregate
  "Aggregation functions for a whole dataframe: reducers that take the
   result so far, start before the first row, and the next value."
  (:refer-clojure :exclude [max min count]))

(def start)

;; single row aggregation functions

(defn max
  [a b]
  (if (or (= a start) (> (compare b a) 0))
    b
    a))

(defn min
  [a b]
  (if (or (= a start) (< (compare b a) 0))
    b
    a))

(defn sum
  [a b]
  (if (= a start)
    b
    (+ a b)))

(defn count
  [a b]
  (if (= a start)
    1
    (inc a)))

;; multi-row aggregation functions

(defn smallest3
  "return the smallest three entries"
  [a b]
  (cond
    (= start a) [b]
    :else (take 3 (sort (conj a b)))))

(defn smallestk
  "return the smallest k entries (the performance is better with smaller k)"
  [a b k]
  (cond
    (= start a) [b]
    :else (take k (sort (conj a b)))))

(defn largest3
  "return the largest three entries"
  [a b]
  (cond
    (= start a) [b]
    :else (take 3 (sort (fn [a b] (compare b a)) (conj a b)))))

(defn largestk
  "return the largest k entries (the performance is better with smaller k)"
  [a b k]
  (cond
    (= start a) [b]
    :else (take k (sort (fn [a b] (compare b a)) (conj a b)))))

