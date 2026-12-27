(ns clojask.join
  "Matching one row of dataframe a with the rows of dataframe b, for every
   join but the outer join."
  (:require [clojask.groupby :refer [group-key remembering]]
            [clojask.utils :as u]))

(defn- nearest
  "The row whose cell at index comes closest to bench without passing it:
   the largest one not above bench when forward?, else the smallest one not
   below it. Only cells for which (limit bench cell) holds count; of equal
   ones the first row wins. nil if there is none. A missing value, nil,
   matches nothing."
  [forward? limit bench index rows]
  (let [order (if forward? compare #(compare %2 %1))]
    (reduce (fn [best row]
              (let [cell (nth row index)]
                (if (and (some? cell)
                         (<= (order cell bench) 0)
                         (limit bench cell)
                         (or (nil? best) (pos? (order cell (nth best index)))))
                  row
                  best)))
            nil
            (when (some? bench) rows))))

(defn joined-rows
  "A function from a row of a to the rows it contributes to the join. type
   is 1 (inner), 2 (left or right), 4 (rolling forward) or 5 (rolling
   backward).

   The function is for one thread, since it remembers the groups of b that it
   read last. b-groups holds the rows of b, only the b-count columns the join needs:
   formatted, or for a rolling join as they are, since b-roll is compared
   before b-format applies. A result row is a's cells at a-index followed by
   b's, reordered by write-index."
  [type limit a-keys a-roll a-index a-format b-groups b-roll b-count b-format write-index]
  (let [no-match [(vec (repeat b-count ""))]
        group-of-b (remembering b-groups)
        matches (case (int type)
                  1 (fn [_ rows] rows)
                  2 (fn [_ rows] (or rows no-match))
                  (4 5) (fn [a-row rows]
                          (if-let [row (nearest (= type 4) (or limit (constantly true)) (nth a-row a-roll) b-roll rows)]
                            [(u/gets-format row (range b-count) b-format)]
                            no-match)))]
    (fn [a-row]
      (when-let [b-rows (matches a-row (group-of-b (group-key a-row a-keys)))]
        (let [a-cells (u/gets-format a-row a-index a-format)]
          (map #(u/gets (into a-cells %) write-index) b-rows))))))
