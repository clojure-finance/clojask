(ns core-test
  "The main functions against the expected files in correct_outputs, with
   the groups on disk and in memory."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [clojask.api.aggregate :as agg]
            [clojask.api.gb-aggregate :as gb]
            [clojask.dataframe :as ck]))

(def output-dir "test/clojask/test_outputs/")

(defn- employees []
  (ck/dataframe "test/clojask/Employees-example.csv" :if-header true))

(defn- salaries []
  (ck/set-type (employees) "Salary" "double"))

(defn- dated [path]
  (ck/set-type (ck/dataframe path) "UpdateDate" "date:yyyy/MM/dd"))

(defn- joined [join & args]
  (apply join (dated "test/clojask/Employees-example.csv") (dated "test/clojask/Employees-info-example.csv") args))

(def cases
  "Expected file, the function that makes the dataframe, compute's options."
  [["1-1" #(-> (salaries)
               (ck/operate - "Salary")
               (ck/set-formatter "Salary" (fn [s] (str s "!"))))
    :order true]
   ["1-2" #(-> (salaries)
               (ck/filter "Salary" (fn [salary] (<= salary 800)))
               (ck/operate str ["Employee" "Salary"] "new-col"))]
   ["1-3" #(-> (salaries)
               (ck/group-by ["Department"])
               (ck/aggregate gb/max ["Salary"] ["new-Salary"]))]
   ["1-4" #(joined ck/left-join ["Employee"] ["Employee"])]
   ["1-5" #(joined ck/right-join ["Employee"] ["Employee"])]
   ["1-6" #(joined ck/inner-join ["Employee"] ["Employee"])
    :select ["2_Employee" "2_EmployeeName" "2_DayOff" "2_UpdateDate" "1_Employee" "1_EmployeeName" "1_Department" "1_Salary" "1_UpdateDate"]]
   ["1-7" #(joined ck/rolling-join-forward ["EmployeeName"] ["EmployeeName"] "UpdateDate" "UpdateDate")]
   ["1-8" #(joined ck/rolling-join-backward ["EmployeeName"] ["EmployeeName"] "UpdateDate" "UpdateDate")]
   ["1-9" employees :select ["Employee" "EmployeeName"]]
   ["1-10" #(ck/aggregate (salaries) agg/max ["Salary"] ["new-Salary"])]
   ["1-11" #(ck/group-by (employees) ["Department"])]
   ["1-12" #(joined ck/outer-join ["Employee"] ["Employee"])
    :select ["1_Department" "1_Salary" "1_UpdateDate" "2_Employee" "2_EmployeeName" "2_DayOff" "2_UpdateDate"]]])

(defn- table
  "The header and the sorted rows of a CSV file."
  [path]
  (let [[header & rows] (str/split-lines (slurp path))]
    [header (sort rows)]))

(deftest computes-write-the-expected-files
  (io/make-parents output-dir "x")
  (doseq [[file make-df & opts] cases
          in-memory [false true]]
    (testing (str file ", in-memory " in-memory)
      (let [path (str output-dir file ".csv")
            result (apply ck/compute (make-df) 8 path :in-memory in-memory opts)]
        (is (instance? clojask.classes.DataFrame.DataFrame result))
        (is (= (table (str "test/clojask/correct_outputs/" file ".csv")) (table path)))))))

(deftest plain-compute-keeps-the-input-order
  (is (= ["1" "2" "3" "4" "5" "6" "7"]
         (map first (rest (ck/compute (employees) 8 nil))))))

(deftest column-names-follow-reorder-and-rename
  (let [df (employees)]
    (ck/reorder-col df ["Employee" "Department" "EmployeeName" "Salary" "UpdateDate"])
    (is (= ["Employee" "Department" "EmployeeName" "Salary" "UpdateDate"] (ck/get-col-names df)))
    (ck/rename-col df "Department" "new-Department")
    (is (= ["Employee" "new-Department" "EmployeeName" "Salary" "UpdateDate"] (ck/get-col-names df)))))
