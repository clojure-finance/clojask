(ns regression-test
  "Computes that each exercised a bug fixed in 2.0.5 or later."
  (:require [clojure.test :refer :all]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojask.dataframe :as ck]
            [clojask.api.aggregate :as agg]
            [clojask.api.gb-aggregate :as gb]
            [clojask.classes.DataFrame :refer [debug]]
            [clojask.extensions.bind :as bind]
            [clojask-io.input :refer [read-excel]])
  (:import [com.clojask.exception TypeException OperationException]))

(def input "test/clojask/Employees-example.csv")
(def dir "test/clojask/test_outputs/regression/")

(defn- out [name] (let [f (str dir name)] (io/make-parents f) f))

(defn- lines [path]
  (with-open [r (io/reader path)] (vec (line-seq r))))

(deftest compute-without-output-path-returns-rows
  (let [df (ck/dataframe input)
        rows (ck/compute df 1 nil)]
    (is (= 8 (count rows)) "header and seven rows")
    (is (= (ck/get-col-names df) (vec (first rows))))))

(deftest select-keeps-order-beyond-eight-columns
  (testing "a dataframe from a function, written to a file, with 10 columns selected in reverse"
    (let [names (mapv #(str "c" %) (range 10))
          df (ck/dataframe (fn [] [names (mapv str (range 10))]))
          path (out "select-order.csv")]
      (ck/compute df 1 path :select (vec (reverse names)))
      (is (= [(str/join "," (reverse names)) (str/join "," (map str (reverse (range 10))))]
             (lines path))))))

(deftest header-false-result-keeps-first-row
  (let [result (ck/compute (ck/dataframe input) 1 (out "no-header.csv") :header false)]
    (is (= 7 (count (lines (out "no-header.csv")))))
    (is (= 7 (count (ck/preview result 100 100))) "the returned dataframe reads no header")))

(deftest rolling-join-backward-picks-nearest-and-applies-limit
  (let [a-path (out "roll-a.csv")
        b-path (out "roll-b.csv")]
    (spit a-path "k,t\nx,2020/12/01\n")
    (spit b-path "k,t,v\nx,2020/12/20,far\nx,2020/12/05,near\n")
    (doseq [in-memory [false true]]
      (testing (str "in-memory " in-memory)
        (let [a (ck/dataframe a-path)
              b (ck/dataframe b-path)
              nearest (out "roll-nearest.csv")
              limited (out "roll-limited.csv")]
          (ck/compute (ck/rolling-join-backward a b ["k"] ["k"] "t" "t") 1 nearest :in-memory in-memory)
          (is (= "x,2020/12/01,x,2020/12/05,near" (second (lines nearest))))
          (ck/compute (ck/rolling-join-backward a b ["k"] ["k"] "t" "t" :limit (fn [_ b-val] (not= b-val "2020/12/05")))
                      1 limited :in-memory in-memory)
          (is (= "x,2020/12/01,x,2020/12/20,far" (second (lines limited)))))))))

(deftest aggregate-over-no-rows-writes-empty-cell
  (let [df (ck/dataframe input)
        path (out "empty-aggregate.csv")]
    (ck/set-type df "Salary" "double")
    (ck/filter df "Salary" (fn [_] false))
    (ck/aggregate df agg/max ["Salary"] ["Salary-max"])
    (ck/compute df 1 path)
    (is (not-any? #(str/includes? % "Unbound") (lines path)))))

(deftest formatter-on-unselected-column-is-not-applied-elsewhere
  (let [df (ck/dataframe input)
        path (out "formatter-position.csv")]
    (ck/set-type df "Salary" "double")
    (ck/set-formatter df "EmployeeName" #(str % "!"))
    (ck/group-by df ["Department"])
    (ck/aggregate df gb/max ["Salary"] ["Salary-max"])
    (ck/compute df 1 path)
    (is (= 5 (count (lines path))) "header and four departments")
    (is (not-any? #(str/includes? % "!") (lines path)))))

(defn- temp-dirs
  "The temporary directories of computes under .clojask/."
  []
  (->> (.listFiles (io/file ".clojask"))
       (map #(.getName %))
       (filterv #(re-matches #"\d+-\d+" %))))

(deftest group-files-deleted-when-compute-finishes
  (let [df (ck/dataframe input)
        path (out "group-clean.csv")]
    (ck/set-type df "Salary" "double")
    (ck/group-by df ["Department"])
    (ck/aggregate df gb/mean ["Salary"] ["mean-salary"])
    (ck/compute df 2 path)
    (is (< 1 (count (lines path))))
    (is (= [] (temp-dirs)))))

(deftest join-files-deleted-when-compute-finishes
  (let [a (ck/dataframe input)
        b (ck/dataframe input)
        path (out "join-clean.csv")]
    (ck/compute (ck/inner-join a b ["Employee"] ["Employee"]) 2 path)
    (is (< 1 (count (lines path))))
    (is (= [] (temp-dirs)))))

(deftest join-swaps-larger-side-but-keeps-column-order
  (let [a-path (out "order-a.csv")
        b-path (out "order-b.csv")]
    (spit a-path "k,av\nx,a1\n")
    (spit b-path (str "k,bv,bw\nx,b1,b2\n" (str/join "" (repeat 20 "y,f1,f2\n"))))
    (doseq [in-memory [false true]]
      (testing (str "in-memory " in-memory)
        (let [a (ck/dataframe a-path)
              b (ck/dataframe b-path)
              inner (out "order-inner.csv")
              outer (out "order-outer.csv")
              selected (out "order-selected.csv")]
          (ck/compute (ck/inner-join a b ["k"] ["k"]) 1 inner :in-memory in-memory)
          (is (= ["1_k,1_av,2_k,2_bv,2_bw" "x,a1,x,b1,b2"] (lines inner)))
          (ck/compute (ck/outer-join a b ["k"] ["k"]) 1 outer :in-memory in-memory)
          (is (= "1_k,1_av,2_k,2_bv,2_bw" (first (lines outer))))
          (is (contains? (set (lines outer)) "x,a1,x,b1,b2"))
          (is (= 22 (count (lines outer))) "header, one match, twenty unmatched b rows")
          (ck/compute (ck/inner-join a b ["k"] ["k"]) 1 selected :select ["2_bv" "1_av"] :in-memory in-memory)
          (is (= ["2_bv,1_av" "b1,a1"] (lines selected))))))))

(deftest sort-orders-rows-by-the-trending-list
  (let [df (ck/dataframe input)
        path (out "sorted.csv")]
    (ck/set-type df "Salary" "double")
    (ck/sort df ["+" "Department" "-" "Salary"] path)
    (is (= ["Employee,EmployeeName,Department,Salary,UpdateDate"
            "7,Amy,11,50000,2020/11/26"
            "2,Bob,11,600,2020/12/01"
            "1,Alice,11,300,2020/12/12"
            "4,Daniel,12,1000,2020/12/05"
            "3,Carla,12,900,2020/12/03"
            "5,Evelyn,13,800,2020/12/03"
            "6,Ferdinand,21,700,2020/12/05"]
           (lines path)))))

(deftest reorder-col-keeps-operations-filters-and-types
  (let [df (ck/dataframe input)
        path (out "reorder.csv")
        order ["UpdateDate" "Employee" "EmployeeName" "Department" "Salary"]]
    (ck/set-type df "Employee" "int")
    (ck/operate df inc "Employee")
    (ck/filter df "Salary" #(> (Integer/parseInt %) 800))
    (ck/set-formatter df "Department" #(str "D" %))
    (ck/reorder-col df order)
    (is (= order (ck/get-col-names df)))
    (ck/compute df 1 path)
    (is (= ["UpdateDate,Employee,EmployeeName,Department,Salary"
            "2020/12/03,4,Carla,D12,900"
            "2020/12/05,5,Daniel,D12,1000"
            "2020/11/26,8,Amy,D11,50000"]
           (lines path)))
    (is (= {"UpdateDate" "2020/12/03" "Employee" "4" "EmployeeName" "Carla" "Department" "D12" "Salary" "900"}
           (update (first (ck/preview df 100 1 :format true)) "Employee" str)))))

(deftest delete-col-and-select-col-choose-the-output-columns
  (let [df (ck/dataframe input)
        path (out "delete.csv")]
    (ck/operate df #(str % "!") "EmployeeName")
    ;; a filter on a column that is deleted afterwards still applies
    (ck/filter df "Salary" #(> (Integer/parseInt %) 800))
    (ck/delete-col df ["Salary" "UpdateDate"])
    (is (= ["Employee" "EmployeeName" "Department"] (ck/get-col-names df)))
    (ck/compute df 1 path)
    (is (= ["Employee,EmployeeName,Department" "3,Carla!,12" "4,Daniel!,12" "7,Amy!,11"] (lines path)))
    (ck/select-col df ["Department" "Employee"])
    (is (= ["Employee" "Department"] (ck/get-col-names df)) "select-col keeps the current order")
    (ck/operate df str ["Employee" "Department"] "Both")
    (is (= ["Employee" "Department" "Both"] (ck/get-col-names df)) "a new column is added to the output")
    (is (= [["Employee" "Department" "Both"] ["3" "12" "312"] ["4" "12" "412"] ["7" "11" "711"]]
           (mapv vec (ck/compute df 1 nil))))
    (is (= {"Employee" "3" "Department" "12" "Both" "312"} (first (ck/preview df 100 1))))))

(deftest aggregate-can-use-a-deleted-column
  (let [df (ck/dataframe input)
        path (out "delete-aggregate.csv")]
    (ck/set-type df "Salary" "double")
    (ck/delete-col df ["Salary" "EmployeeName"])
    (ck/group-by df ["Department"])
    (ck/aggregate df gb/max ["Salary"] ["Salary-max"])
    (is (= 4 (count (ck/preview df 100 10))))
    (ck/compute df 1 path)
    (is (= 5 (count (lines path))) "header and four departments")
    (is (= "Department,Salary-max" (first (lines path))))))

(deftest joins-use-the-output-columns-of-each-side
  (doseq [in-memory [false true]]
    (testing (str "in-memory " in-memory)
      (let [a (ck/dataframe input)
            b (ck/dataframe "test/clojask/Employees-info-example.csv")
            path (out "join-view.csv")
            swapped (out "join-view-swapped.csv")
            selected (out "join-view-selected.csv")]
        (ck/select-col a ["Employee" "Salary"])
        (ck/reorder-col a ["Salary" "Employee"])
        ;; the join key of b is deleted from b's output, not from the join
        (ck/delete-col b ["Employee" "UpdateDate"])
        (let [j (ck/inner-join a b ["Employee"] ["Employee"])]
          (is (= ["1_Salary" "1_Employee" "2_EmployeeName" "2_DayOff"] (ck/get-col-names j)))
          (ck/compute j 1 path :in-memory in-memory)
          (is (= "1_Salary,1_Employee,2_EmployeeName,2_DayOff" (first (lines path))))
          (is (contains? (set (lines path)) "300,1,Alice,20")))
        (testing "the larger side second, so the join swaps internally"
          (let [j (ck/inner-join b a ["Employee"] ["Employee"])]
            (ck/compute j 1 swapped :in-memory in-memory)
            (is (= "1_EmployeeName,1_DayOff,2_Salary,2_Employee" (first (lines swapped))))
            (is (contains? (set (lines swapped)) "Alice,20,300,1"))
            (ck/compute j 1 selected :select ["2_Employee" "1_DayOff"] :in-memory in-memory)
            (is (contains? (set (lines selected)) "1,20"))))))))

(deftest column-functions-reject-bad-input
  (let [df (ck/dataframe input)
        names (ck/get-col-names df)]
    (is (thrown? TypeException (ck/delete-col df ["Nope"])))
    (is (thrown? TypeException (ck/select-col df ["Employee" "Nope"])))
    (is (thrown? OperationException (ck/delete-col df names)))
    (is (thrown? TypeException (ck/reorder-col df ["Employee"])))
    (is (thrown? TypeException (ck/reorder-col df (assoc names 1 "Employee"))))
    (is (= names (ck/get-col-names df)) "a rejected call changes nothing")
    (ck/delete-col df ["Salary"])
    (is (thrown? TypeException (ck/reorder-col df names)) "a deleted column is not output any more")
    (ck/group-by df ["Department"])
    (is (thrown? OperationException (ck/delete-col df ["Employee"])))
    (is (thrown? OperationException (ck/reorder-col df ["Department"])))))

(defn- excel-rows [path]
  (mapv vec (:data (read-excel path "Sheet1"))))

(deftest compute-writes-xlsx
  (testing "a simple compute"
    (let [df (ck/dataframe input)
          path (out "employees.xlsx")
          result (ck/compute df 1 path)]
      (is (= (ck/compute df 1 nil) (excel-rows path)))
      (is (= (ck/get-col-names df) (ck/get-col-names result)) "returns a dataframe read from the file")))
  (testing "a group-by aggregate, without header"
    (let [df (ck/dataframe input)
          path (out "groups.xlsx")]
      (ck/group-by df "Department")
      (ck/aggregate df gb/max "Salary")
      (ck/compute df 1 path :header false)
      (is (= (set (rest (ck/compute df 1 nil))) (set (excel-rows path))))))
  (testing "an Excel input written back to xlsx, which used the input's csv writer"
    (let [src (out "employees.xlsx")
          path (out "employees-copy.xlsx")]
      (ck/compute (ck/dataframe input) 1 src)
      (ck/compute (ck/dataframe (fn [] (read-excel src "Sheet1" :stat true))) 1 path)
      (is (= (excel-rows src) (excel-rows path))))))

(deftest compute-rejects-xls-output
  (let [path (out "employees.xls")]
    (spit path "keep me")
    (is (thrown-with-msg? TypeException #"\.xlsx only" (ck/compute (ck/dataframe input) 1 path)))
    (is (= "keep me" (slurp path)) "the existing file is not deleted")))

(defn- rem10 [n] (rem n 10))

(deftest group-by-named-function
  (testing "a top-level defn, as in the docs, used to crash group-by"
    (let [df (ck/dataframe input)]
      (ck/set-type df "Department" "int")
      (ck/set-type df "Salary" "int")
      (ck/group-by df [rem10 "Department"])
      (ck/aggregate df gb/max "Salary" "max")
      (is (= ["rem10(Department)" "max"] (ck/get-col-names df)))
      (is (= #{["1" "50000"] ["2" "1000"] ["3" "800"]}
             (set (map vec (rest (ck/compute df 1 nil))))))))
  (testing "names of other function kinds"
    (doseq [[f col] [[inc "inc(Salary)"]
                     [(fn [n] n) "fn(Salary)"]
                     [(fn my-key [n] n) "my-key(Salary)"]]]
      (let [df (ck/dataframe input)]
        (ck/set-type df "Salary" "int")
        (ck/group-by df [f "Salary"])
        (is (= col (first (ck/get-col-names df))))))))

(defn- in-parallel
  "(f i) for every i below n, each on its own thread, all started together."
  [n f]
  (let [start (promise)
        results (mapv (fn [i] (future @start (f i))) (range n))]
    (deliver start true)
    (mapv deref results)))

(deftest concurrent-computes-do-not-share-group-files
  (let [n 4
        ks (map #(str "k" %) (range 20))
        left (fn [i] (out (str "concurrent-input-left-" i ".csv")))
        right (fn [i] (out (str "concurrent-input-right-" i ".csv")))]
    ;; the same keys in every input, but values that tell the inputs apart
    (dotimes [i n]
      (spit (left i) (str "k,v\n" (str/join (for [_ (range 20) k ks] (str k "," i "\n")))))
      (spit (right i) (str "k,w\n" (str/join (for [k ks] (str k ",w" i "\n"))))))
    (testing "group-by and aggregate"
      (let [path #(out (str "concurrent-group-" % ".csv"))]
        (in-parallel n (fn [i]
                         (let [df (ck/dataframe (left i))]
                           (ck/set-type df "v" "int")
                           (ck/group-by df ["k"])
                           (ck/aggregate df gb/sum ["v"] ["sum"])
                           (ck/compute df 2 (path i)))))
        (dotimes [i n]
          (is (= (set (map #(str % "," (* 20 i)) ks))
                 (set (rest (lines (path i)))))))))
    (doseq [[label join] [["inner" ck/inner-join] ["left" ck/left-join] ["outer" ck/outer-join]]]
      (testing (str label " join")
        (let [path #(out (str "concurrent-" label "-" % ".csv"))]
          (in-parallel n (fn [i]
                           (ck/compute (join (ck/dataframe (left i)) (ck/dataframe (right i)) ["k"] ["k"])
                                       2 (path i))))
          (dotimes [i n]
            (is (= (frequencies (for [_ (range 20) k ks] (str k "," i "," k ",w" i)))
                   (frequencies (rest (lines (path i))))))))))
    (is (= [] (temp-dirs)))))

(deftest concurrent-set-type-keeps-each-date-format
  (let [results (in-parallel 8 (fn [i]
                                 (let [[pattern cell] (if (even? i)
                                                        ["yyyy-MM-dd" "2020-03-04"]
                                                        ["dd/MM/yyyy" "04/03/2020"])]
                                   (dotimes [_ 20]
                                     (let [df (ck/dataframe (fn [] [["d"] [cell]]))]
                                       (ck/set-type df "d" (str "date:" pattern))
                                       (when (not= [["d"] [cell]] (ck/compute df 1 nil))
                                         (throw (Exception. (str "wrong output for " pattern))))))
                                   :ok)))]
    (is (= (repeat 8 :ok) results))))

(deftest temp-dirs-of-dead-processes-are-deleted
  (let [process (.start (ProcessBuilder. ["true"]))
        _ (.waitFor process)
        group-file (fn [pid] (io/file ".clojask" (str pid "-1") "group"))
        dead (group-file (.pid process))
        live (group-file (.pid (java.lang.ProcessHandle/current)))]
    (try
      (doseq [file [dead live]]
        (io/make-parents file)
        (spit file "x"))
      (ck/compute (ck/dataframe input) 1 nil)
      (is (not (.exists (.getParentFile dead))) "left by a crashed run")
      (is (.exists live) "may belong to a running compute")
      (finally
        (doseq [file [dead live]]
          (io/delete-file file true)
          (io/delete-file (.getParentFile file) true))))))

(defn- rows
  "The rows that compute returns for df, without the header."
  [df & opts]
  (rest (apply ck/compute df 2 nil opts)))

(deftest sort-leaves-files-alone-when-it-cannot-run
  (let [path (out "sort-in.csv")
        other (out "sort-other.csv")]
    (spit path "a\n2\n1\n")
    (spit other "precious")
    (is (thrown? OperationException (ck/sort (ck/dataframe path) ["+" "a"] path)) "the output is the input")
    (is (= ["a" "2" "1"] (lines path)))
    (is (thrown? TypeException (ck/sort (ck/dataframe path) ["a"] other)) "no sort direction")
    (is (= ["precious"] (lines other)))
    (is (thrown? OperationException (ck/sort (ck/dataframe path) ["+" "a"] (out "sort-other.xlsx"))) "Excel output")
    (is (not (.exists (io/file (out "sort-other.xlsx")))))))

(deftest sort-without-header-sorts-the-first-row-too
  (let [path (out "sort-no-header.csv")
        sorted (out "sort-no-header-out.csv")]
    (spit path "2\n3\n1\n")
    (ck/sort (ck/dataframe path :if-header false) ["+" "Col_1"] sorted)
    (is (= ["1" "2" "3"] (lines sorted)))))

(deftest bound-dataframes-refuse-an-input-as-output
  (let [[a b] (map out ["bind-a.csv" "bind-b.csv"])]
    (spit a "a\n1\n")
    (spit b "b\n2\n")
    (doseq [bind [bind/cbind bind/cbind-csv bind/rbind bind/rbind-csv]
            path [a b]]
      (is (thrown? OperationException (ck/compute (bind a b) 1 path))))
    (is (= [["1" "2"]] (rows (bind/cbind a b))))
    (is (= [["1"] ["2"] ["1"]] (rows (bind/rbind-csv a b a))))))

(deftest print-length-does-not-cut-group-files
  (binding [*print-length* 2]
    (is (= [["1" "x" "y" "1" "x" "y"]]
           (rows (ck/left-join (ck/dataframe (fn [] [["a" "b" "c"] ["1" "x" "y"]]))
                               (ck/dataframe (fn [] [["a" "b" "c"] ["1" "x" "y"]]))
                               "a" "a"))))))

(deftest group-keys-can-be-long-or-of-any-type
  (let [long-key (apply str (repeat 300 "x"))
        day (java.time.LocalDate/parse "2020-01-02")]
    (doseq [in-memory [false true]]
      (testing (str "in-memory " in-memory)
        (is (= [[long-key "2"] ["XXG" "1"] ["xxa" "1"]]
               (rows (doto (ck/dataframe (fn [] [["k"] [long-key] ["XXG"] [long-key] ["xxa"]]))
                       (ck/group-by "k")
                       (ck/aggregate gb/count "k" "n"))
                     :in-memory in-memory))
            "groups come in the order of their first rows")
        (is (= [[(str day) "3"]]
               (rows (doto (ck/dataframe (fn [] [["d" "v"] [(str day) "1"] [(str day) "2"]]))
                       (ck/set-parser "d" #(java.time.LocalDate/parse %))
                       (ck/set-formatter "d" str)
                       (ck/set-type "v" "int")
                       (ck/group-by "d")
                       (ck/aggregate gb/sum "v" "sum"))
                     :in-memory in-memory)))
        (is (= [["NaN" "2"]]
               (rows (doto (ck/dataframe (fn [] [["d"] ["NaN"] ["NaN"]]))
                       (ck/set-type "d" "double")
                       (ck/group-by "d")
                       (ck/aggregate gb/count "d" "n"))
                     :in-memory in-memory)))))))

(deftest select-any-columns-of-a-group-by
  (let [df #(doto (ck/dataframe (fn [] [["k" "j" "v"] ["a" "x" "1"] ["a" "x" "2"] ["b" "y" "3"]]))
              (ck/group-by ["k" "j"])
              (ck/aggregate gb/min "v" "lo")
              (ck/aggregate gb/max "v" "hi"))]
    (is (= [["a" "2"] ["b" "3"]] (rows (df) :select ["k" "hi"])))
    (is (= [["2" "x" "1"] ["3" "y" "3"]] (rows (df) :select ["hi" "j" "lo"])))
    (is (= [["x"] ["y"]] (rows (df) :select "j")))))

(deftest join-formats-the-right-columns-after-delete-col
  (doseq [in-memory [false true]]
    (let [a (doto (ck/dataframe (fn [] [["k" "gone" "v"] ["1" "g" "5"]]))
              (ck/set-formatter "v" #(str % "!"))
              (ck/delete-col "gone"))
          b (ck/dataframe (fn [] [["k" "w"] ["1" "4"]]))]
      (is (= [["1" "5!" "1" "4"]] (rows (ck/left-join a b "k" "k") :in-memory in-memory)))
      (is (= [["1" "5!" "1" "4"]] (rows (ck/rolling-join-forward a b "k" "k" "v" "w") :in-memory in-memory)))
      (is (= [["1" "5!" "1" "4"]] (rows (ck/outer-join a b "k" "k") :in-memory in-memory))))))

(deftest duplicate-column-names-become-unique
  (is (= ["a2" "b" "a3" "a1"] (ck/get-col-names (ck/dataframe (fn [] [["a" "b" "a" "a1"] ["1" "2" "3" "4"]]))))))

(deftest formatted-preview-agrees-with-compute-on-function-keys
  (let [df (doto (ck/dataframe (fn [] [["v"] ["12"]]))
             (ck/set-type "v" "int")
             (ck/set-formatter "v" #(str "$" %))
             (ck/group-by [inc "v"]))]
    (is (= [["$13"]] (rows df)))
    (is (= [{"inc(v)" "$13"}] (ck/preview df 10 10 :format true)))))

(deftest preview-aggregates-the-whole-sample
  (let [df #(doto (ck/dataframe (fn [] (cons ["k" "v"] (for [i (range 100)] [(str "k" (mod i 20)) (str i)]))))
              (ck/set-type "v" "int"))
        groups (doto (df) (ck/group-by "k") (ck/aggregate gb/max "v" "max"))]
    (testing "return-size limits the result, not the rows that are aggregated"
      (is (= [{"max" 99}] (ck/preview (ck/aggregate (df) agg/max "v" "max") 1000 10)))
      (is (= [{"k" "k0" "max" 80} {"k" "k1" "max" 81}] (ck/preview groups 1000 2))))
    (testing "groups come in the order of compute"
      (is (= (map first (rows groups)) (map #(get % "k") (ck/preview groups 1000 100)))))))

(deftest aggregates-are-formatted-with-and-without-group-by
  (let [df #(doto (ck/dataframe (fn [] [["k" "t" "v"] ["a" "02/01/2020" "1"] ["a" "" "2"] ["a" "03/05/2020" "3"]]))
              (ck/set-type "t" "date:dd/MM/yyyy")
              (ck/set-type "v" "int")
              (ck/set-formatter "v" (fn [v] (str "$" v))))
        whole #(ck/aggregate (df) agg/max ["v" "t"] ["v-max" "t-max"])
        grouped #(doto (df) (ck/group-by "k") (ck/aggregate gb/max ["v" "t"] ["v-max" "t-max"]))]
    (is (= [["$3" "03/05/2020"]] (rows (whole))))
    (is (= [["03/05/2020"]] (rows (whole) :select "t-max")))
    (is (= [["a" "$3" "03/05/2020"]] (rows (grouped))))
    (is (= [{"v-max" "$3" "t-max" "03/05/2020"}] (ck/preview (whole) 10 10 :format true)))
    (testing "several rows, and none"
      (is (= [["$1"] ["$2"] ["$3"]] (rows (ck/aggregate (df) agg/smallest3 "v" "low"))))
      (is (= [[""]] (rows (ck/aggregate (ck/filter (df) "k" (fn [_] false)) agg/max "v" "max")))))))

(deftest blank-cells-in-a-date-column-with-a-pattern
  (let [df #(ck/dataframe (fn [] [["t"] ["2020/01/02"] [""] [%]]))]
    (is (= [["2020/01/02"] [""] ["2020/03/04"]] (rows (ck/set-type (df "2020/03/04") "t" "date:yyyy/MM/dd"))))
    (is (thrown? OperationException (ck/set-type (df "04-03-2020") "t" "date:yyyy/MM/dd")) "but not another format")))

(deftest a-count-of-dates-is-text-like-other-results
  (is (= [["a" "2"]]
         (rows (doto (ck/dataframe (fn [] [["k" "d"] ["a" "2020-01-02"] ["a" ""]]))
                 (ck/set-type "d" "date")
                 (ck/group-by "k")
                 (ck/aggregate gb/count "d" "n"))))))

(deftest select-aggregates-of-a-whole-dataframe
  (let [df #(doto (ck/dataframe (fn [] [["x" "y" "z"] ["1" "2" "3"] ["4" "5" "6"]]))
              (ck/aggregate agg/max ["x" "y" "z"] ["mx" "my" "mz"]))]
    (testing "the header names the selected columns, not the first ones"
      (is (= [["mz"] ["6"]] (ck/compute (df) 1 nil :select ["mz"])))
      (is (= [["mz" "mx"] ["6" "4"]] (ck/compute (df) 1 nil :select ["mz" "mx"])))
      (is (= [["my" "mz"] ["5" "6"]] (ck/compute (df) 1 nil :exclude "mx"))))
    (testing "a column selected twice"
      (is (= [["mx" "mx" "my"] ["4" "4" "5"]] (ck/compute (df) 1 nil :select ["mx" "mx" "my"]))))))

(deftest group-by-column-in-a-vector-of-its-own
  (let [df (doto (ck/dataframe (fn [] [["a" "b"] ["1" "2"]]))
             (ck/group-by [[str "a"] ["b"]]))]
    (is (= [["str(a)" "b"] ["1" "2"]] (ck/compute df 1 nil)))))

(deftest joins-ignore-group-by-and-aggregate
  (let [a #(doto (ck/dataframe (fn [] [["k" "v"] ["1" "2"] ["3" "4"]]))
             (ck/filter "v" (fn [v] (= v "2")))
             (ck/group-by "k")
             (ck/aggregate gb/count "v" "n"))
        b #(ck/dataframe (fn [] [["k" "w"] ["1" "5"]]))]
    (is (= [["1_k" "1_v" "2_k" "2_w"] ["1" "2" "1" "5"]]
           (ck/compute (ck/left-join (a) (b) "k" "k") 1 nil)
           (ck/compute (ck/inner-join (a) (b) "k" "k") 1 nil)))
    (is (= [["1_k" "1_w" "2_k" "2_v"] ["1" "5" "1" "2"]]
           (ck/compute (ck/inner-join (b) (a) "k" "k") 1 nil)))
    (let [grouped (a)]
      (ck/left-join grouped (b) "k" "k")
      (is (= ["k" "n"] (ck/get-col-names grouped)) "the dataframe itself stays grouped"))))

(deftest quoted-cells-survive-a-compute
  (let [content "name,city\n\"Lee, Ann\",\"New\nYork\"\n\"Bo \"\"B\"\"\",HK\n"
        [path copy grouped] (map out ["quoted.csv" "quoted-copy.csv" "quoted-group.csv"])]
    (spit path content)
    (ck/compute (ck/dataframe path) 2 copy)
    (is (= content (slurp copy)))
    (is (= [["Lee, Ann" "New\nYork"] ["Bo \"B\"" "HK"]] (rows (ck/dataframe copy))))
    (doseq [in-memory [false true]]
      (ck/compute (doto (ck/dataframe path) (ck/group-by "city") (ck/aggregate gb/max "name" "max"))
                  2 grouped :in-memory in-memory)
      (is (= [["New\nYork" "Lee, Ann"] ["HK" "Bo \"B\""]] (rows (ck/dataframe grouped)))))))

(deftest rolling-joins-skip-missing-roll-values
  (let [df (fn [& vs] (doto (ck/dataframe (fn [] (into [["k" "v"]] (map (fn [v] ["a" v])) vs)))
                        (ck/set-type "v" "int")))]
    (doseq [in-memory [false true]
            opts [[] [:limit (fn [a b] (< (abs (- a b)) 10))]]]
      (is (= [["a" "" "" ""] ["a" "5" "a" "3"] ["a" "1" "" ""]]
             (rows (apply ck/rolling-join-forward (df "" "5" "1") (df "" "3") "k" "k" "v" "v" opts) :in-memory in-memory)))
      (is (= [["a" "" "" ""] ["a" "5" "" ""] ["a" "1" "a" "3"]]
             (rows (apply ck/rolling-join-backward (df "" "5" "1") (df "3" "") "k" "k" "v" "v" opts) :in-memory in-memory))))))

(deftest errors-name-their-cause
  (is (thrown-with-msg? TypeException #"no-such-file.csv" (ck/dataframe "no-such-file.csv")))
  (is (thrown-with-msg? OperationException #"IndexOutOfBounds"
                        (ck/group-by (ck/dataframe (fn [] [["a" "b"] ["1"]])) "b"))
      "an exception without a message"))

(deftest blank-lines-and-a-byte-order-mark-are-skipped
  (let [f (java.io.File/createTempFile "clojask" ".csv")]
    (try
      (spit f "\uFEFFid,name\r\n2,b\r\n\r\n1,\"a\n\na\"\r\n\r\n")
      (let [df (doto (ck/dataframe (str f)) (ck/set-type "id" "int"))]
        (is (= ["id" "name"] (ck/get-col-names df)))
        (is (= [["2" "b"] ["1" "a\n\na"]] (rows df))))
      (finally (.delete f)))))

(deftest a-failed-run-keeps-the-old-output
  (let [names #(set (.list (io/file (.getParent (io/file (out "x"))))))
        boom (fn [_ _] (throw (Exception. "boom")))
        df #(ck/dataframe input)]
    (doseq [[label file run] [["compute" "keep.csv" #(ck/compute (df) 2 % :output boom)]
                              ["without a header" "keep.csv" #(ck/compute (df) 2 % :header false :output boom)]
                              ["aggregate" "keep.csv" #(ck/compute (doto (df) (ck/aggregate agg/max ["Salary"])) 2 % :output boom)]
                              ["sort" "keep.csv" #(ck/sort (doto (df) (ck/set-parser "Salary" (fn [_] (throw (Exception. "boom"))))) ["+" "Salary"] %)]
                              ["Excel" "keep.xlsx" #(ck/compute (df) 2 % :melt (fn [_] (throw (Exception. "boom"))))]]]
      (testing label
        (let [path (out file)]
          (spit path "precious")
          (let [before (names)]
            (reset! debug true)
            (try
              (is (thrown? Exception (run path)))
              (finally (reset! debug false)))
            (is (= "precious" (slurp path)))
            (is (= before (names)) "no temporary file is left")))))))

(deftest output-replaces-an-older-file
  (let [path (out "replace.csv")
        temp (io/file (str path ".clojask-tmp"))]
    (spit path "old\n")
    (spit temp "left by a run that was killed\n")
    (ck/compute (ck/dataframe input) 2 path)
    (is (= (lines input) (lines path)))
    (is (not (.exists temp)))
    (spit path "old\n")
    (ck/sort (ck/dataframe input) ["+" "Employee"] path)
    (is (= (lines input) (lines path)))))

(deftest output-that-is-not-a-regular-file
  (let [device (io/file "/dev/null")]
    (when (.exists device)
      (ck/compute (ck/dataframe input) 2 (str device) :output (fn [_ _]))
      (is (.exists device))
      (is (not (.isFile device)))))
  (is (thrown-with-msg? java.io.FileNotFoundException #"folder of the output file .* does not exist"
                        (ck/compute (ck/dataframe input) 2 (str dir "no-such-folder/x.csv")))))

(deftest filter-on-a-calculated-column
  (let [calls (atom 0)
        df #(doto (ck/dataframe input)
              (ck/set-type "Salary" "int")
              (ck/operate (fn [salary] (swap! calls inc) (* 2 salary)) "Salary" "twice"))
        want (rows (doto (df) (ck/filter "Salary" #(> (* 2 %) 1500))))]
    (is (< 0 (count want) 7))
    (is (= want (rows (doto (df) (ck/filter "twice" #(> % 1500))))))
    (is (= want (rows (doto (df) (ck/filter ["twice" "Salary"] (fn [twice salary] (and (= twice (* 2 salary)) (> twice 1500))))))))
    (testing "the column is calculated once per row"
      (let [df (doto (df) (ck/filter "twice" #(> % 1500)))]
        (reset! calls 0)
        (rows df)
        (is (= 7 @calls))))
    (testing "a deleted column still filters"
      (is (= (map butlast want)
             (rows (doto (df) (ck/filter "twice" #(> % 1500)) (ck/delete-col "twice"))))))
    (testing "preview and group-by"
      (is (= (count want) (count (ck/preview (doto (df) (ck/filter "twice" #(> % 1500))) 100 100))))
      (is (= (rows (doto (df)
                     (ck/filter "Salary" #(< 750 % 2500))
                     (ck/group-by "Department")
                     (ck/aggregate gb/count "Salary" "n")))
             (rows (doto (df)
                     (ck/filter "twice" #(< 1500 % 5000))
                     (ck/group-by "Department")
                     (ck/aggregate gb/count "Salary" "n"))))))
    (testing "a value that cannot be calculated reaches the predicate as nil"
      (let [df (ck/dataframe (fn [] (cons ["n"] (map (comp vector str) (range 200)))))]
        (ck/set-type df "n" "int")
        (ck/operate df (fn [n] (if (= n 150) (throw (Exception. "boom")) n)) "n" "same")
        (ck/filter df "same" #(or (nil? %) (>= % 198)))
        (let [warnings (java.io.StringWriter.)]
          (binding [*err* warnings]
            (is (= [["150" ""] ["198" "198"] ["199" "199"]] (rows df))))
          (is (re-find #"1 value could not be calculated" (str warnings))))
        (is (thrown? Exception (rows df :exception true)))))))

(deftest sort-reads-the-input-like-compute
  (testing "a tab-separated file with commas and quotes in its cells"
    (let [path (out "sort-in.tsv")
          sorted (out "sort-out.tsv")]
      (spit path "name\tn\nb x\t2\n\"a,\"\"z\"\"\"\t3\n\nc\t1\n")
      (is (= "Sorted in total 3 rows." (ck/sort (ck/dataframe path) ["+" "n"] sorted)))
      (is (= ["name\tn" "c\t1" "b x\t2" "\"a,\"\"z\"\"\"\t3"] (lines sorted)))
      (testing "into a file of another format"
        (ck/sort (ck/dataframe path) ["-" "name"] (out "sort-out.csv"))
        (is (= ["name,n" "c,1" "b x,2" "\"a,\"\"z\"\"\",3"] (lines (out "sort-out.csv")))))))
  (testing "a byte order mark is not part of the first cell"
    (let [path (out "sort-bom.csv")
          sorted (out "sort-bom-out.csv")]
      (spit path "\uFEFFb,2\na,3\nc,1\n")
      (ck/sort (ck/dataframe path :if-header false) ["+" "Col_1"] sorted)
      (is (= ["a,3" "b,2" "c,1"] (lines sorted)))))
  (testing "rows from a function, typed keys, equal rows in input order"
    (let [df (ck/dataframe (fn [] [["k" "n" "i"] ["b" "10" "0"] ["a" "9" "1"] ["b" "9" "2"] ["a" "10" "3"] ["b" "10" "4"]]))
          sorted (out "sort-fn.csv")]
      (ck/set-type df "n" "int")
      (ck/sort df ["+" "k" "-" "n"] sorted)
      (is (= ["k,n,i" "a,10,3" "a,9,1" "b,10,0" "b,10,4" "b,9,2"] (lines sorted)))
      (ck/sort df ["-" "n"] sorted)
      (is (= ["k,n,i" "b,10,0" "a,10,3" "b,10,4" "a,9,1" "b,9,2"] (lines sorted))))))

(deftest sort-larger-than-memory
  (let [text-rows (for [i (range 500)]
                    [(str (mod (* i 7919) 101)) (str "cell, \"" i "\"") (if (zero? (mod i 50)) "two\nlines" "x")])
        ;; numbers and dates stay what they are in the temporary files
        value-rows (for [i (range 500)]
                     [(mod (* i 7919) 101) (java.util.Date. (* 1000000 (long i))) (java.time.LocalDate/ofEpochDay i)])
        sorted (out "sort-chunks.csv")
        result (fn [rows]
                 (ck/sort (ck/dataframe (fn [] (cons ["k" "a" "b"] rows))) ["-" "k"] sorted)
                 (slurp sorted))]
    (doseq [[name rows] [["text" text-rows] ["values" value-rows]]]
      (testing name
        (let [want (result rows)]
          (is (= 501 (count (:data (clojask-io.input/read-file sorted)))))
          (doseq [[chunk merged] [[0 2] [0 256] [20000 3]]]
            (testing (str "chunks of " chunk " bytes, " merged " files merged at a time")
              (with-redefs [clojask.sort/max-chunk chunk
                            clojask.sort/max-merged merged]
                (is (= want (result rows)))))))))
    (is (= [] (remove #{"tmp.csv"} (.list (io/file ".clojask")))) "no temporary directories are left")))

(defn- top_level-sum [values] (reduce + values))

(deftest default-names-of-aggregates
  (let [names (fn [func]
                (ck/get-col-names (doto (ck/dataframe input)
                                    (ck/set-type "Salary" "int")
                                    (ck/group-by "Department")
                                    (ck/aggregate func "Salary"))))]
    (is (= ["Department" "max(Salary)"] (names gb/max)))
    (is (= ["Department" "top_level_sum(Salary)"] (names top_level-sum)))
    (is (= ["Department" "fn(Salary)"] (names (fn [values] (first values)))))
    (is (= ["Department" "fn(Salary)"] (names (comp first sort))))
    (is (= ["Department" "top-two(Salary)"] (names (fn top-two [values] (str (take 2 (sort values)))))))
    (testing "without group-by"
      (is (= ["fn(Salary)"] (ck/get-col-names (doto (ck/dataframe input)
                                                (ck/set-type "Salary" "int")
                                                (ck/aggregate (fn [a b] b) "Salary"))))))))

(deftest dates-parsed-and-formatted-by-many-workers
  (testing "each worker has its own date formats, so none garbles the dates of another"
    (let [day (fn [i] (format "%04d-%02d-%02d" (+ 1990 (mod i 40)) (inc (mod i 12)) (inc (mod (* i 7) 28))))
          rows (for [i (range 20000)]
                 (let [[y m d] (str/split (day i) #"-")]
                   [(day i) (str d "/" m "/" y) (str y m d)]))
          df (doto (ck/dataframe (fn [] (cons ["iso" "dmy" "ymd"] rows)))
               (ck/set-type "iso" "date")
               (ck/set-type "dmy" "date:dd/MM/yyyy")
               (ck/set-type "ymd" "datetime:yyyyMMdd")
               (ck/operate (fn [^java.util.Date d] (.format (java.text.SimpleDateFormat. "yyyy-MM-dd") d)) "dmy" "dmy-iso"))
          result (rest (ck/compute df 8 nil))]
      (is (= (map #(conj % (first %)) rows) result)))))

(deftest filters-of-any-number-of-columns
  (let [row (fn [i] [(str i) (str (mod i 3)) (str (mod i 5))])
        df #(doto (ck/dataframe (fn [] (cons ["a" "b" "c"] (map row (range 30)))))
              (ck/set-type "a" "int"))
        kept (fn [pred] (map row (clojure.core/filter pred (range 30))))
        same? #(= (mod % 3) (mod % 5))]
    (is (= (kept #(< % 20)) (rows (doto (df) (ck/filter "a" #(< % 20))))))
    (is (= (kept same?) (rows (doto (df) (ck/filter ["b" "c"] =)))))
    (is (= (kept #(and (even? %) (same? %)))
           (rows (doto (df) (ck/filter ["a" "b" "c"] (fn [a b c] (and (even? a) (= b c))))))))
    (testing "several filters, in compute and in preview"
      (let [df (doto (df)
                 (ck/filter "a" #(< % 20))
                 (ck/filter ["b" "c"] =)
                 (ck/filter ["a" "b" "c"] (fn [a _ _] (even? a))))
            want (kept #(and (< % 20) (same? %) (even? %)))]
        (is (= [0 2 16] (map (comp parse-long first) want)))
        (is (= want (rows df)))
        (is (= (count want) (count (ck/preview df 100 100))))))))

(deftest outer-join-leaves-the-missing-side-empty-like-a-left-join
  (doseq [in-memory [false true]]
    (let [a #(ck/dataframe (fn [] [["k" "v"] ["1" "a1"] ["2" "a2"]]))
          b #(ck/dataframe (fn [] [["k" "w"] ["2" "b2"] ["3" "b3"]]))]
      (is (= [["1" "a1" "" ""] ["2" "a2" "2" "b2"]]
             (rows (ck/left-join (a) (b) "k" "k") :in-memory in-memory)))
      (is (= [["1" "a1" "" ""] ["2" "a2" "2" "b2"] ["" "" "3" "b3"]]
             (rows (ck/outer-join (a) (b) "k" "k") :in-memory in-memory))))))

(deftest dates-that-do-not-exist-are-not-rolled-over
  (let [df (doto (ck/dataframe (fn [] [["d"] ["2020-02-29"] ["2020-02-31"] ["2021-13-01"]]))
             (ck/set-type "d" "date"))
        warnings (java.io.StringWriter.)]
    (binding [*err* warnings]
      (is (= [["2020-02-29"] [""] [""]] (rows df))))
    (is (re-find #"2 cells did not fit" (str warnings))))
  (testing "with a pattern, such a cell is an error"
    (is (thrown? OperationException
                 (ck/set-type (ck/dataframe (fn [] [["d"] ["31/02/2020"]])) "d" "date:dd/MM/yyyy")))))
