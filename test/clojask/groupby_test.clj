(ns groupby-test
  "The rows of a group-by or join on disk, whether they still fit in memory
   or were written to the temporary file in many chunks."
  (:require [clojure.test :refer :all]
            [clojure.java.io :as io]
            [clojask.dataframe :as ck]
            [clojask.api.aggregate :as agg]
            [clojask.api.gb-aggregate :as gb]
            [clojask.engine :as engine]
            [clojask.groupby :as groupby]
            [clojask.utils :as u])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def ^:private rows
  "[key row] pairs of a few groups, with cells that are hard to write to a
   file of lines."
  (vec (for [i (range 500)]
         [[(mod (* i i) 13) (when (odd? i) "é")]
          [i nil (str "line\nbreak \"" i "\" 香港 \r") (/ i 4.0) ""]])))

(defn- filled
  [groups]
  (doseq [[key row] rows]
    (groupby/add-row groups key row))
  groups)

(defn- contents
  [groups]
  (mapv (fn [key] [key (vec (groupby/group-rows groups key))]) (groupby/group-keys groups)))

(deftest groups-on-disk-equal-groups-in-memory
  (let [want (contents (filled (groupby/make-groups true)))]
    (doseq [limit [0 1000 1000000]]
      (testing (str "at most " limit " characters pending")
        (with-redefs [groupby/max-pending limit]
          (let [groups (filled (groupby/make-groups false))]
            (try
              (is (= want (contents groups)))
              (is (nil? (groupby/group-rows groups ["no such key"])))
              (is (every? #(= want %) (doall (pmap (fn [_] (contents groups)) (range 8))))
                  "several threads can read at once")
              (finally
                (groupby/delete-groups groups)))))))))

(deftest groupby-into-a-directory
  (testing "the files that clojure-backtesting's clojask-script reads"
    (doseq [limit [0 1000000]]
      (with-redefs [groupby/max-pending limit]
        (let [dir (str (Files/createTempDirectory "clojask-groups" (make-array FileAttribute 0)) "/")
              df (ck/dataframe (fn [] [["date" "id"] ["d1" "a"] ["d2" "b"] ["d1" "c"]]))]
          (try
            (ck/group-by df "date")
            (is (= "success"
                   (engine/start-groupby 2 1 df dir (.getGroupbyKeys (:row-info df)) [0 1] false)))
            (is (= {(u/encode-str "[\"d1\"]") "[\"d1\" \"a\"]\n[\"d1\" \"c\"]\n"
                    (u/encode-str "[\"d2\"]") "[\"d2\" \"b\"]\n"}
                   (into {} (map (juxt #(.getName %) slurp)) (.listFiles (io/file dir)))))
            (finally
              (u/delete-temp-dir dir))))))))

(deftest lazy-rows
  (let [want (contents (filled (groupby/make-groups true)))
        lazy-contents (fn [groups]
                        (mapv (fn [key] [key (vec (groupby/lazy-group-rows groups key))]) (groupby/group-keys groups)))]
    (is (= want (lazy-contents (filled (groupby/make-groups true)))))
    (doseq [limit [0 1000 1000000]]
      (testing (str "at most " limit " characters pending")
        (with-redefs [groupby/max-pending limit]
          (let [groups (filled (groupby/make-groups false))]
            (try
              (is (= want (lazy-contents groups)))
              (is (nil? (groupby/lazy-group-rows groups ["no such key"])))
              (finally
                (groupby/delete-groups groups)))))))))

(defn- grouped
  "A dataframe grouped by k, with the aggregates in functions, by name."
  [functions]
  (let [df (ck/dataframe (fn [] (cons ["k" "v" "w"]
                                      (for [i (range 3000)]
                                        [(str (mod i 7)) (str (mod (* i 37) 101)) (str (/ (mod (* i 53) 97) 8.0))]))))]
    (ck/set-type df "v" "int")
    (ck/set-type df "w" "double")
    (ck/group-by df "k")
    (doseq [[name [f col]] functions]
      (ck/aggregate df f col name))
    df))

(defn- aggregated
  [functions & opts]
  (apply ck/compute (grouped functions) 2 nil opts))

(deftest running-aggregates
  (let [given {"max" gb/max "min" gb/min "sum" gb/sum "count" gb/count "mean" gb/mean}
        functions (fn [wrap] (into {} (for [[name f] given col ["v" "w"]] [(str name "-" col) [(wrap f) col]])))
        ;; a function that is not in gb/running gets the values of each group
        want (aggregated (functions (fn [f] #(f %))))]
    (is (= 8 (count want)))
    (testing "the given functions that keep a running value have the result that they have on a group's values"
      (is (= want (aggregated (functions identity)))))
    (testing "and keep no rows"
      (let [running (grouped (functions identity))
            other (grouped (assoc (functions identity) "median" [gb/median "v"]))]
        (with-redefs [groupby/make-groups (fn [_] (throw (Exception. "groups made")))]
          (is (= want (ck/compute running 2 nil)))
          (is (thrown? Exception (ck/compute other 2 nil))))))
    (testing "also when only the keys are selected"
      (is (= (aggregated {"n" [#(count %) "v"]} :select "k")
             (aggregated {"n" [gb/count "v"]} :select "k"))))))

(deftest aggregates-of-groups-on-disk
  (doseq [functions [{"max" [gb/max "v"] "median" [gb/median "w"] "mode" [#(first (gb/mode %)) "v"]
                      "sd" [gb/sd "w"] "skew" [gb/skew "v"] "nth" [#(nth % 5) "w"] "peek" [peek "v"]}
                     {"smallest3" [gb/smallest3 "v"] "largest3" [gb/largest3 "w"]
                      "smallestk" [#(gb/smallestk % 3) "w"] "largestk" [#(gb/largestk % 3) "v"]}]]
    (let [want (aggregated functions :in-memory true)]
      (is (<= 8 (count want)))
      (doseq [limit [0 1000000]]
        (with-redefs [groupby/max-pending limit]
          (is (= want (aggregated functions))))))))

(deftest remembered-groups
  (let [want (into {} (contents (filled (groupby/make-groups true))))
        ;; every key several times, in runs and far apart, and one without a group
        asked (concat (mapcat #(repeat 3 %) (keys want)) [["no such key"]] (shuffle (mapcat #(repeat 2 %) (keys want))))
        k (first (keys want))]
    (doseq [in-memory [true false]
            cells [0 1000 1000000]] ;; a group has up to 195 cells
      (testing (str "in memory " in-memory ", at most " cells " cells remembered")
        (with-redefs [groupby/max-pending 0
                      groupby/max-remembered cells]
          (let [groups (filled (groupby/make-groups in-memory))
                rows (groupby/remembering groups)]
            (try
              (is (= (map want asked) (map #(some-> (rows %) vec) asked)))
              (when-not in-memory
                (testing "a group is parsed again only if it is no longer remembered"
                  (let [before (rows k)]
                    (is (= (pos? cells) (identical? before (rows k))))
                    (run! rows (keys want))
                    (is (= (= 1000000 cells) (identical? before (rows k)))))))
              (finally
                (groupby/delete-groups groups)))))))))

(deftest java-time-values-in-group-files
  (testing "printed rows are read back"
    (let [row [(java.time.LocalDate/parse "2020-01-02")
               (java.time.LocalDateTime/parse "2020-01-02T03:04:05")
               (java.time.Instant/parse "2020-01-02T03:04:05Z")
               (java.time.ZonedDateTime/parse "2020-01-02T03:04:05+08:00[Asia/Hong_Kong]")
               (java.time.Duration/ofMinutes 90)
               (java.time.YearMonth/of 2020 2)
               java.time.Month/MARCH
               "text" 1 2.5 nil (java.util.Date. 0)]]
      (is (= row (groupby/read-row (pr-str row))))
      (is (thrown-with-msg? Exception #"java.lang.Object cannot be read back.*:in-memory true"
                            (groupby/read-row (pr-str [(Object.)]))))))
  (testing "a group-by that keeps its rows in a file"
    (with-redefs [groupby/max-pending 0]
      (let [df (doto (ck/dataframe (fn [] [["k" "d"] ["a" "2020-01-02"] ["b" "2020-03-01"] ["a" "2019-12-31"]]))
                 (ck/set-parser "d" #(java.time.LocalDate/parse %))
                 (ck/group-by "k")
                 (ck/aggregate (fn [days] (str (first (sort days)))) "d" "first"))]
        (is (= [["a" "2019-12-31"] ["b" "2020-03-01"]] (rest (ck/compute df 2 nil))))))))

(deftest rows-are-written-as-they-print
  (testing "append-row writes what (str row) does, and read-row reads it back"
    (let [rows [["a" "q\"uo\\te\n\t\r\f\b" nil 1 -5 0 -0.0 1.0 -2.5E-10 1.0E20 4.9E-324
                 123456789012345678 -999999999999999999 true false "ünï✓" "" "a b" "[1 2]" "nil" "1.5"]
                [1234567890123456789 Long/MIN_VALUE Long/MAX_VALUE 12N 1.5M 1/3]
                [:k 'sym \c [1 "x ]" {:a 1}] (java.util.Date. 0) #{1}]
                [] [nil] [""] [" "]]]
      (binding [*print-readably* true]
        (doseq [row rows]
          (let [line (StringBuilder.)]
            (groupby/append-row line row)
            (is (= (str row "\n") (str line)))
            (let [back (groupby/read-row (str row))]
              (is (= row back))
              (is (= (map class row) (map class back)))))))))
  (testing "values that do not equal themselves"
    (binding [*print-readably* true]
      (let [row [Double/NaN Double/POSITIVE_INFINITY Double/NEGATIVE_INFINITY]
            line (StringBuilder.)]
        (groupby/append-row line row)
        (is (= (str row "\n") (str line)))
        (is (= (pr-str row) (pr-str (groupby/read-row (str row))))))))
  (testing "a line that only looks like plain numbers is left to the reader"
    (doseq [line ["[012]" "[1e5]" "[+1]" "[0x1F]" "[1 [2]]" "[1.5M]" "[a]" "[-]" "[1E5]"]]
      (is (= (read-string line) (groupby/read-row line))))
    (doseq [line ["[1.5.2]" "[1E]" "[1 2"]]
      (is (thrown? Exception (groupby/read-row line))))))

(deftest running-aggregates-of-your-own
  (let [product (gb/running-aggregate {:step *})
        rows (gb/running-aggregate {:first (constantly 1) :step (fn [n _] (inc n))})
        spread (gb/running-aggregate {:first (fn [x] [x x])
                                      :step (fn [[low high] x] [(min low x) (max high x)])
                                      :result (fn [[low high]] (- high low))})
        own {"product" [product "w"] "rows" [rows "v"] "spread" [spread "v"]}
        want (aggregated {"product" [#(reduce * %) "w"] "rows" [#(count %) "v"]
                          "spread" [#(- (reduce max %) (reduce min %)) "v"]})]
    (testing "have the result that their steps have on a group's values, and keep no rows"
      (let [alone (grouped own)
            with-sum (grouped (assoc own "sum" [gb/sum "v"]))]
        (with-redefs [groupby/make-groups (fn [_] (throw (Exception. "groups made")))]
          (is (= want (ck/compute alone 2 nil)))
          (is (= want (ck/compute with-sum 2 nil :select ["k" "product" "rows" "spread"]))))))
    (testing "work as functions of a group's values next to one that needs them all"
      (is (= want (aggregated (assoc own "median" [gb/median "v"]) :select ["k" "product" "rows" "spread"])))
      (is (= 24 (product [1 2 3 4])))
      (is (= 6 (spread [3 9 4]))))
    (testing "are named fn(column) unless they get a name"
      (let [df (doto (ck/dataframe (fn [] [["k" "v"] ["a" "1"]]))
                 (ck/set-type "v" "int")
                 (ck/group-by "k")
                 (ck/aggregate product "v"))]
        (is (= ["k" "fn(v)"] (ck/get-col-names df)))))
    (testing "need a step"
      (is (thrown? IllegalArgumentException (gb/running-aggregate {:first identity}))))))

(deftest temporary-files-in-another-directory
  (let [dir (str (Files/createTempDirectory "clojask-test" (make-array FileAttribute 0)))
        root (io/file dir ".clojask")
        seen (atom nil)
        make u/make-temp-dir]
    (try
      (System/setProperty "clojask.temp-dir" dir)
      (with-redefs [groupby/max-pending 0
                    u/make-temp-dir (fn [] (let [made (make)] (reset! seen made) made))]
        (is (= 8 (count (aggregated {"median" [gb/median "v"]})))))
      (is (= (.getCanonicalPath root) (.getCanonicalPath (.getParentFile (io/file @seen)))))
      (is (= ["tmp.csv"] (vec (.list root))) "the group file is gone")
      (finally
        (System/clearProperty "clojask.temp-dir")
        (u/delete-temp-dir dir)))))

(defn- joins
  "The rows of every kind of join of two small dataframes that share keys
   0 to 3, b with 50 rows a key."
  [& options]
  (let [a #(ck/dataframe (fn [] (cons ["k" "t"] (for [i (range 40)] [(str (mod i 5)) (format "%03d" (* 7 i))]))))
        b #(ck/dataframe (fn [] (cons ["k" "t" "x"] (for [i (range 200)] [(str (mod i 4)) (format "%03d" i) (str "x\n" i)]))))]
    (mapv (fn [join] (apply ck/compute (join (a) (b)) 2 nil options))
          [#(ck/inner-join %1 %2 ["k"] ["k"])
           #(ck/left-join %1 %2 ["k"] ["k"])
           #(ck/right-join %1 %2 ["k"] ["k"])
           #(ck/outer-join %1 %2 ["k"] ["k"])
           #(ck/rolling-join-forward %1 %2 ["k"] ["k"] "t" "t")
           #(ck/rolling-join-backward %1 %2 ["k"] ["k"] "t" "t")])))

(deftest large-groups-of-a-join-are-read-lazily
  (let [want (joins :in-memory true)]
    (is (= [1601 1609 1601 1609 41 41] (map count want)))
    (doseq [pending [0 1000000]]
      (testing (str "with at most " pending " characters pending")
        (with-redefs [groupby/max-pending pending
                      groupby/max-whole 0]
          (is (= want (joins)))))))
  (testing "such a group is not parsed as a whole, nor remembered"
    (with-redefs [groupby/max-pending 0
                  groupby/max-whole 100]
      (let [groups (groupby/make-groups false)]
        (try
          (dotimes [i 50]
            (groupby/add-row groups ["large"] [i "some text"]))
          (groupby/add-row groups ["small"] [1 "some text"])
          (let [rows (groupby/remembering groups)]
            (is (= (for [i (range 50)] [i "some text"]) (rows ["large"])))
            (is (not (vector? (rows ["large"]))))
            (is (= [[1 "some text"]] (rows ["small"])))
            (is (vector? (rows ["small"])))
            (is (nil? (rows ["none"]))))
          (finally
            (groupby/delete-groups groups)))))))

(deftest whole-number-keys-of-any-class
  (let [a (ck/dataframe (fn [] [["k" "v"] ["1" "a"] ["2" "b"] ["3" "c"]]))
        b (ck/dataframe (fn [] [["k" "w"] ["2" "x"] ["3" "y"] ["4" "z"]]))
        as-integer (fn [s] (Integer/parseInt s))
        as-bigint (fn [s] (bigint s))]
    (testing "an Integer or BigInt key matches the long of the same value"
      (is (= [["2" "b" "2" "x"] ["3" "c" "3" "y"]]
             (rest (ck/compute (ck/inner-join a b [[as-integer "k"]] [[parse-long "k"]]) 2 nil))
             (rest (ck/compute (ck/inner-join a b [[parse-long "k"]] [[as-bigint "k"]]) 2 nil :in-memory true)))))
    (is (= [1 2 3] (groupby/group-key [(int 1) 2N (short 3)] [[nil 0] [nil 1] [nil 2]])))
    (is (= [2.0 "2" 100000000000000000000N] (groupby/group-key [2.0 "2" 100000000000000000000N] [[nil 0] [nil 1] [nil 2]])))))

(deftest either-kind-of-aggregate-function
  (testing "the functions of clojask.api.aggregate in a group-by"
    (doseq [[wrapped functions other]
            [[{"max" [#(gb/max %) "v"] "min" [#(gb/min %) "w"] "sum" [#(gb/sum %) "v"] "count" [#(gb/count %) "w"]}
              {"max" [agg/max "v"] "min" [agg/min "w"] "sum" [agg/sum "v"] "count" [agg/count "w"]}
              gb/median]
             [{"smallest3" [#(gb/smallest3 %) "v"] "largest3" [#(gb/largest3 %) "w"]}
              {"smallest3" [agg/smallest3 "v"] "largest3" [agg/largest3 "w"]}
              #(gb/smallestk % 3)]]]
      (let [want (aggregated wrapped)
            width (inc (count functions))]
        (is (<= 8 (count want)))
        (is (= want (aggregated functions)))
        (testing "keep no rows, and neither do gb/smallest3 and gb/largest3"
          (doseq [df (cond-> [(grouped functions)]
                       (functions "smallest3")
                       (conj (grouped {"smallest3" [gb/smallest3 "v"] "largest3" [gb/largest3 "w"]})))]
            (with-redefs [groupby/make-groups (fn [_] (throw (Exception. "groups made")))]
              (is (= want (ck/compute df 2 nil))))))
        (testing "next to a function that needs the rows"
          (with-redefs [groupby/max-pending 0]
            (is (= want (map #(subvec % 0 width) (aggregated (assoc functions "other" [other "v"])))))))))
    (is (= ["k" "sum(v)"] (ck/get-col-names (doto (grouped {}) (ck/aggregate agg/sum "v"))))))
  (testing "the running functions of clojask.api.gb-aggregate on a whole dataframe"
    (let [values (for [i (range 3000)] (mod (* i 37) 101))
          whole (fn [& functions]
                  (let [df (ck/dataframe (fn [] (cons ["v"] (map (comp vector str) values))))]
                    (ck/set-type df "v" "int")
                    (doseq [f functions]
                      (ck/aggregate df f "v"))
                    df))
          product (gb/running-aggregate {:first bigint :step * :result #(mod % 1000003)})
          df (whole gb/max gb/min gb/sum gb/count gb/mean)]
      (ck/aggregate df product "v" "product")
      (ck/aggregate df agg/max "v" "also max")
      (is (= [["max(v)" "min(v)" "sum(v)" "count(v)" "mean(v)" "product" "also max"]
              (mapv str [(apply max values) (apply min values) (apply + values) 3000
                         (double (/ (apply + values) 3000)) (mod (apply * (map bigint values)) 1000003)
                         (apply max values)])]
             (ck/compute df 2 nil)))
      (is (= [[100] [100] [100]] (map vals (ck/preview (whole gb/largest3) 3000 10))))
      (testing "without rows: an empty cell"
        (is (= [["mean(v)"] [""]]
               (ck/compute (doto (whole gb/mean) (ck/filter "v" neg?)) 2 nil)))))))
