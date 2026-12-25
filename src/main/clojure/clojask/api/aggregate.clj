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

(defn smallestk
  "return the smallest k entries (the performance is better with smaller k)"
  [a b k]
  (if (= start a)
    [b]
    (take k (sort (conj a b)))))

(defn smallest3
  "return the smallest three entries"
  [a b]
  (smallestk a b 3))

(defn largestk
  "return the largest k entries (the performance is better with smaller k)"
  [a b k]
  (if (= start a)
    [b]
    (take k (sort #(compare %2 %1) (conj a b)))))

(defn largest3
  "return the largest three entries"
  [a b]
  (largestk a b 3))
