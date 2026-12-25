(ns failure-test
  "The warnings about cells that do not fit their type and values that could
   not be calculated."
  (:require [clojure.test :refer :all]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojask.dataframe :as ck]
            [clojask-io.input :as cio]
            [clojask-io.output :as output]
            [clojask.api.aggregate :as agg]
            [clojask.api.gb-aggregate :as gb]
            [clojask.classes.DataFrame :refer [debug]])
  (:import [com.clojask.exception ExecutionException]))

(def dir "test/clojask/test_outputs/failure/")

;; Normally a function that throws in the first 100 rows is rejected at once;
;; debug mode skips that check, so that small files can fail in compute.
(use-fixtures :each (fn [f]
                      (reset! debug true)
                      (try (f) (finally (reset! debug false)))))

(defn- csv
  "The path of a new file with these lines."
  [name & lines]
  (let [path (str dir name)]
    (io/make-parents path)
    (spit path (str (str/join "\n" lines) "\n"))
    path))

(defn- compute
  "[rows warnings] of an in-memory compute."
  [df & opts]
  (let [err (java.io.StringWriter.)
        rows (binding [*err* err] (apply ck/compute df 4 nil opts))]
    [rows (str err)]))

(defn- pay
  "Four people, of whom bob and cat have no number as their pay."
  []
  (doto (ck/dataframe (csv "pay.csv" "name,pay" "ann,10" "bob," "cat,x" "dan,4"))
    (ck/set-type "pay" "int")))

(deftest failures-are-counted-per-column
  (let [[rows warning] (compute (doto (pay)
                                  (ck/operate inc "pay")
                                  (ck/operate (fn [name pay] (if (= name "dan") (throw (Exception. "no dan")) (str name pay)))
                                              ["name" "pay"] "both")))]
    (is (= [["name" "pay" "both"] ["ann" "11" "ann10"] ["bob" "" "bob"] ["cat" "" "cat"] ["dan" "5" ""]] rows))
    (is (= 2 (count (str/split-lines warning))) "one for cat's x, one for these")
    (is (str/includes? warning "3 values could not be calculated"))
    (is (str/includes? warning "2 in \"pay\", 1 in \"both\""))
    (is (str/includes? warning "The first was \"pay\" in data row 2, calculated from [\"\"]"))))

(deftest no-failures-no-warning
  (let [people #(doto (pay) (ck/filter "name" (fn [name] (not= "cat" name))))]
    (is (= "" (second (compute (people)))) "an empty cell is a missing value")
    (is (= "" (second (compute (doto (people) (ck/operate #(some-> % inc) "pay"))))))))

(defn- typed
  "Rows with cells that do not fit the types int, double and date."
  []
  (doto (ck/dataframe (csv "typed.csv" "i,x,d" "1,1.5,2020-01-02" "1.5,2,02/01/2020" "y, ," "9223372036854775808,z,2020-01-02"))
    (ck/set-type "i" "int")
    (ck/set-type "x" "double")
    (ck/set-type "d" "date")))

(deftest cells-that-do-not-fit-their-type-are-counted
  (let [[rows warning] (compute (typed))]
    (is (= [["i" "x" "d"] ["1" "1.5" "2020-01-02"] ["" "2.0" nil] ["" "" nil] ["" "" "2020-01-02"]] rows))
    (is (= (str "WARNING: 5 cells did not fit the type of the column and became empty:"
                " 3 in \"i\" (int), 1 in \"x\" (double), 1 in \"d\" (date)."
                " The first was \"1.5\" in \"i\", data row 2.\n")
           warning)))
  (is (str/includes? (second (compute (typed) :exception true)) "5 cells") "they are not exceptions")
  (is (str/includes? (second (compute (typed) :select "x")) "1 cell did") "only the columns needed"))

(deftest a-cell-used-more-than-once-is-counted-once
  (let [[_ warning] (compute (doto (typed)
                               (ck/filter "i" (constantly true))
                               (ck/filter "i" (constantly true))
                               (ck/operate vector ["i" "i"] "pair")))]
    (is (str/includes? warning "3 in \"i\" (int)"))))

(deftest cells-read-by-a-filter-are-counted
  (let [[rows warning] (compute (doto (typed) (ck/filter "i" #(= 1 %))) :select "d")]
    (is (= [["d"] ["2020-01-02"]] rows))
    (is (str/includes? warning "3 cells did not fit") "the rows were dropped because of them")
    (is (str/includes? warning "3 in \"i\" (int)."))))

(deftest unparsed-cells-in-group-by-aggregate-and-joins
  (doseq [in-memory [false true]]
    (is (str/includes? (second (compute (doto (typed) (ck/group-by ["i"]) (ck/aggregate gb/count ["d"] ["n"])) :in-memory in-memory))
                       "3 in \"i\" (int), 1 in \"d\" (date)"))
    (is (= 2 (count (str/split-lines (second (compute (ck/inner-join (typed) (typed) ["i"] ["i"]) :in-memory in-memory)))))
        "one warning per dataframe"))
  (is (str/includes? (second (compute (doto (typed) (ck/aggregate agg/count ["x"] ["n"])))) "1 in \"x\" (double)")))

(deftest unparsed-cells-are-added-up-over-batches
  (reset! debug false)
  (let [path (apply csv "unparsed.csv" "i" (map #(if (< 1300 %) (str "n" %) %) (range 1 5001)))
        [_ warning] (compute (doto (ck/dataframe path) (ck/set-type "i" "int")))]
    (is (str/includes? warning "3700 cells"))
    (is (str/includes? warning "The first was \"n1301\" in \"i\", data row 1301."))))

(deftest a-set-parser-parser-may-return-nil
  (is (= "" (second (compute (doto (pay) (ck/set-parser "pay" parse-long)))))))

(deftest int-is-64-bit
  (is (= [["v"] ["3000000001"] ["-9223372036854775807"]]
         (first (compute (doto (ck/dataframe (csv "big.csv" "v" "3000000000" "-9223372036854775808"))
                           (ck/set-type "v" "int")
                           (ck/operate inc "v")))))))

(deftest types-of-cells-that-are-no-strings
  (let [path (str dir "numbers.xlsx")
        day (.parse (java.text.SimpleDateFormat. "yyyy-MM-dd") "2020-01-02")
        rows (fn [col type]
               (compute (doto (ck/dataframe (fn [] (cio/read-excel path "Sheet1")))
                          (ck/set-type col type))
                        :select col :header false))]
    (io/make-parents path)
    (output/write-excel path "Sheet1" [["n" "d"] [5 day] [2.5 day]])
    (is (= [["5.0"] ["2.5"]] (first (rows "n" "double"))))
    (is (= [["5"] [""]] (first (rows "n" "int"))))
    (is (str/includes? (second (rows "n" "int")) "The first was 2.5 in \"n\", data row 2."))
    (is (= [[["2020-01-02"] ["2020-01-02"]] ""] (rows "d" "date")))
    (is (= [[["02/01/2020"] ["02/01/2020"]] ""] (rows "d" "date:dd/MM/yyyy")))))

(deftest first-failure-is-the-first-in-the-input
  (reset! debug false) ;; the failures start after the rows that are checked
  (let [path (apply csv "long.csv" "i,j" (map #(str % "," %) (range 1 5001)))
        [rows warning] (compute (doto (ck/dataframe path)
                                  (ck/set-type "i" "int")
                                  (ck/filter "i" even?)
                                  (ck/operate #(if (< 1300 %) (throw (Exception. (str "too big: " %))) %) "i")))]
    (is (= 2501 (count rows)))
    (is (str/includes? warning "1850 values"))
    (is (str/includes? warning "data row 1302, calculated from [\"1302\"] (error: too big: 1302)"))))

(deftest only-needed-columns-are-calculated
  (let [df #(doto (pay) (ck/operate inc "pay"))
        ages (csv "ages.csv" "name,age" "ann,30" "bob,40")]
    (doseq [in-memory [false true]]
      (testing (str "in-memory " in-memory)
        (testing "group-by"
          (is (= "" (second (compute (doto (df) (ck/group-by ["name"]) (ck/aggregate gb/count ["name"] ["n"]))
                                     :exception true :in-memory in-memory))))
          (is (str/includes? (second (compute (doto (df) (ck/group-by ["name"]) (ck/aggregate gb/count ["pay"] ["n"]))
                                              :in-memory in-memory))
                             "2 in \"pay\"")))
        (doseq [[label join] [["inner" ck/inner-join] ["left" ck/left-join] ["right" ck/right-join] ["outer" ck/outer-join]]]
          (testing label
            (let [joined #(join (df) (ck/dataframe ages) ["name"] ["name"])]
              (is (= "" (second (compute (joined) :select ["1_name" "2_age"] :exception true :in-memory in-memory))))
              (is (str/includes? (second (compute (joined) :in-memory in-memory)) "2 in \"pay\"")))))))))

(deftest failure-in-a-row-that-is-too-short
  (let [[rows warning] (compute (ck/dataframe (fn [] [["a" "b"] ["1" "2"] ["3"]])))]
    (is (= [["a" "b"] ["1" "2"] ["3" ""]] rows))
    (is (str/includes? warning "1 value could not be calculated and became empty: 1 in \"b\""))
    (is (str/includes? warning "data row 2, calculated from [nil]"))))

(deftest warning-explains-a-failing-aggregate
  (let [err (java.io.StringWriter.)
        total (fn [sum x] (if (= sum agg/start) x (+ sum x)))]
    (binding [*err* err]
      (is (thrown? ExecutionException
                   (ck/compute (doto (pay)
                                 (ck/filter "name" #(not= "ann" %))
                                 (ck/operate inc "pay")
                                 (ck/aggregate (fn [sum x] (if (nil? x) (throw (Exception. "nil")) (total sum x))) ["pay"] ["sum"]))
                               2 nil))))
    (is (str/includes? (str err) "\"pay\" in data row 2"))))
