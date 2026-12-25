(ns failure-test
  "The warning about values that could not be calculated."
  (:require [clojure.test :refer :all]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojask.dataframe :as ck]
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
    (is (= 1 (count (str/split-lines warning))))
    (is (str/includes? warning "3 values could not be calculated"))
    (is (str/includes? warning "2 in \"pay\", 1 in \"both\""))
    (is (str/includes? warning "The first was \"pay\" in data row 2, calculated from [\"\"]"))))

(deftest no-failures-no-warning
  (is (= "" (second (compute (pay)))) "a cell that does not parse as an int is not an error")
  (is (= "" (second (compute (doto (pay) (ck/operate #(some-> % inc) "pay")))))))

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
