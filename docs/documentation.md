## API DOCUMENTATION

### Basic Information

- The APIs below are defined in namespace `clojask.dataframe`.

- Most dataframe manipulation operations are performed lazily (except for `sort`, which runs immediately). They will be executed all at once when `compute` is called. 

- By default (except for Excel input), all columns are assigned with the data type `string` when the dataframe is initialized.

- **[ ]** surrounding the argument indicates an optional operation.

- Without further specification, the return of all these functions is the resultant Clojask dataframe with type `clojask.classes.DataFrame.DataFrame`. Therefore, you can pipeline these functions with `->` macros.

  ```clojure
  (-> (dataframe "xxx.csv")
      (set-type "Colx" "int")
      (operate inc "Colx")
      ...
      (compute 8 "xxx-modified.csv"))
  ```

### API

#### dataframe 

Defines the dataframe and returns a `clojask.classes.DataFrame.DataFrame` 


| Argument                                        | Type                       | Function                                              | Remarks                                                      |
| ----------------------------------------------- | -------------------------- | ----------------------------------------------------- | ------------------------------------------------------------ |
| `input-directory`<br />or<br />`input-function` | String<br /><br />Function | Path of dataset file<br /><br />Source of the dataset | If `input-directory`, the output format is automatically set to correspond to the input format (can be modified by `:output` option during `compute`).<br />The same holds for an `input-function` of the form `(fn [] (clojask-io.input/read-file ... :stat true :output true))`.<br />With any other `input-function` the output follows the extension of the output path, unless `compute` gets an `:output` function.<br />**How to define input-function?**<br />The `input-function` should be a function that returns **lazy** sequence of vectors that represents each row. "Lazy" here is necessary if the dataset is larger than memory. |
| [`:if-header`]                                  | Boolean                    | If the dataset has column names as the first row      | By default `true`. If `false`, the columns are named `Col_1`, `Col_2` and so on. |

A cell in double quotes can contain separators, line breaks and doubled quotes, so `"Lee, Ann",HK` has the two cells `Lee, Ann` and `HK`. (Since 2.1.6; in earlier versions such a row was split inside the quotes.) Blank lines are skipped, and so is the byte order mark that Excel puts at the start of a "CSV UTF-8" file (since 2.1.7).

```clojure
;; defines df as a dataframe from the Employee.csv file
(def df (dataframe "resources/Employee.csv"))

;; define df to be a dataframe with customized separator
(require '[clojask-io.input :as input])
(def df (dataframe (fn [] (input/read-file "resources/Employees.csv" :sep "," :output true :stat true))))

;; define df with a lazy sequence
(def df (dataframe (fn [] (map vector (take 1000 (iterate inc 1)) (take 1000 (repeat 1)))) :if-header false))
```

---

#### print-df

Provides a preview of the resulting data (column headings, datatype, and data) by performing a sample based compute on the current dataframe manipulation operations to be performed by `compute`. **Print the result to the nice-formatted table.**

| Argument        | Type              | Function                                                     | Remarks                  |
| --------------- | ----------------- | ------------------------------------------------------------ | ------------------------ |
| `dataframe`     | clojask.classes.DataFrame.DataFrame | The operated object                                          |                          |
| `[sample size]` | Integer           | Specify the sample size taken from the beginning of the dataframe | Default of 1000 elements |
| `[return size]` | Integer           | The most rows to print                                       | Default of 10 rows       |

```clojure 
(print-df x 1000 10)
;; prints 10 rows of data based on 1000 sample data entries with the current operations 
```

---

#### preview

Provides a preview of the resulting data (column headings, datatype, and data) by performing a sample based compute on the current dataframe manipulation operations to be performed by `compute`. **Return the result as a vector of maps.**

| Argument       | Type              | Function                                                     | Remarks                                                      |
| -------------- | ----------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| `dataframe`    | clojask.classes.DataFrame.DataFrame | The operated object                                          |                                                              |
| `sample size`  | Integer           | Specify the sample size taken from the beginning of the dataframe | Required                                                     |
| `return size`  | Integer           | The most rows to return                                      | Required. Aggregations always use the whole sample.          |
| [`:format`]    | Boolean           | Whether to format the results to string using the *formatters* defined by `set-type` and `set-formatter` | By default, false, i.e. values are kept as their last data type before formatting |

```clojure 
(preview x 1000 10)
;; [{"Employee" "1" "EmployeeName" "Alice" "Department" "11" "Salary" "300"} {...} ...]
```

---

#### get-col-names

Get the column names of the dataframe

| Argument    | Type              | Function            | Remarks |
| ----------- | ----------------- | ------------------- | ------- |
| `dataframe` | clojask.classes.DataFrame.DataFrame | The operated object |         |

**Return**

`get-col-names` returns a clojure.lang.PersistentVector

```clojure
(get-col-names x)
;; columns: ["Employee" "EmployeeName" "Department" "Salary"]
```

---


#### rename-col

Rename the column names in the dataframe

| Argument     | Type              | Function            | Remarks                                               |
| ------------ | ----------------- | ------------------- | ----------------------------------------------------- |
| `dataframe`  | clojask.classes.DataFrame.DataFrame | The operated object |                                                       |
| `old column` | String            | The old column name | Should be an existing column name in dataframe        |
| `new column` | String            | The new column name | Should be a unique column name from the existing ones; an existing name throws a `TypeException` |

```clojure
;; columns: ["Employee" "EmployeeName" "Department" "Salary"]
(rename-col x "Department" "new-Department")
```

---

#### select-col / delete-col

Choose which columns `compute` writes: `select-col` keeps the given columns, `delete-col` drops them. Either way, the remaining columns keep their current order. (Since 2.1.1; in earlier versions both had no effect.)

| Argument    | Type                           | Function                                                        | Remarks                                                      |
| ----------- | ------------------------------ | --------------------------------------------------------------- | ------------------------------------------------------------ |
| `dataframe` | clojask.classes.DataFrame.DataFrame | The operated object                                        |                                                              |
| `columns`   | String / collection of strings | The columns to keep (`select-col`) or to delete (`delete-col`) | Should be existing columns, as listed by `get-col-names`; an unknown name throws a `TypeException`. `delete-col` cannot delete every column. |

- Only the output changes. Filters, operations, types, group-by keys and join keys can still use a deleted column.
- `get-col-names`, `print-df`, `preview` and `compute` follow the chosen columns, and `compute`'s `:select` / `:exclude` pick from them.
- A column created by `operate` afterwards is added at the end.
- Neither can follow `group-by` or `aggregate`; use `compute`'s `:select` there.

```clojure
;; columns: ["Employee" "EmployeeName" "Department" "Salary"]
(select-col x ["Salary" "Employee"])
;; columns: ["Employee" "Salary"]

;; columns: ["Employee" "EmployeeName" "Department" "Salary"]
(delete-col y "Department")
(filter y "Department" (fn [dept] (= dept "11")))
;; columns: ["Employee" "EmployeeName" "Salary"]
;; only the rows of department 11, although the column itself is not written
```

---

#### reorder-col

Change the order of the columns that `compute` writes. (Since 2.1.1; in earlier versions it could drop earlier operations and apply filters and types to the wrong columns.)

| Argument    | Type                  | Function                         | Remarks                                                      |
| ----------- | --------------------- | -------------------------------- | ------------------------------------------------------------ |
| `dataframe` | clojask.classes.DataFrame.DataFrame | The operated object |                                                              |
| `new order` | Collection of strings | All the columns in their new order | Should list every column from `get-col-names` exactly once; otherwise throws a `TypeException` |

Operations, filters and types stay with their columns. Like `select-col` and `delete-col`, it cannot follow `group-by` or `aggregate`. To pick and order the columns of a single `compute`, you can also use its `:select` option.

```clojure
;; columns: ["Employee" "EmployeeName" "Department" "Salary"]
(reorder-col x ["Salary" "Department" "EmployeeName" "Employee"])
;; columns: ["Salary" "Department" "EmployeeName" "Employee"]
```

---

#### filter

Filter the dataframe by rows.

| Argument    | Type                           | Function                                                    | Remarks                                                      |
| ----------- | ------------------------------ | ----------------------------------------------------------- | ------------------------------------------------------------ |
| `dataframe` | clojask.classes.DataFrame.DataFrame              | The operated object                                         |                                                              |
| `columns`   | String / collection of strings | The columns that the predicate function would apply to      |                                                              |
| `predicate` | Function                       | The predicate function to determine if a row should be kept | This function should have the same number of arguments with the above columns and in the same order. Only rows that return `true` will be kept. |

A filter sees the original values, parsed by the column's type: an `operate` on the same column does not change what it filters on, whichever comes first. Of a new column made by `operate` it sees the calculated value, which is calculated once per row even if the column is also written; a value that could not be calculated is `nil` (see the `exception` option of `compute`). The filter keeps working if the column is later deleted.

**Example**

```clojure
(filter x "Salary" (fn [salary] (<= salary 800)))
;; this statement deletes all the rows that have a salary larger than 800
(filter x ["Salary" "Department"] (fn [salary dept] (and (<= salary 800) (= dept "computer science"))))
;; keeps only people from computer science department with salary not larger than 800
(operate x (fn [salary bonus] (+ salary bonus)) ["Salary" "Bonus"] "Pay")
(filter x "Pay" (fn [pay] (> pay 1000)))
;; filters on a calculated column
```

---

#### set-type

Set the data type of a column. As a result, the value will be parsed as the assigned data type when it is used in any subsequent operations.

| Argument    | Type              | Function            | Remarks                                                      |
| ----------- | ----------------- | ------------------- | ------------------------------------------------------------ |
| `dataframe` | clojask.classes.DataFrame.DataFrame | The operated object |                                                              |
| `column`    | String            | Target columns      | Should be existing columns within the dataframe.             |
| `type`      | String            | Type of the column  | The natively supported types are `int`, `double`, `string`, `date` and `datetime`. A date type can carry a `java.text.SimpleDateFormat` pattern, such as `date:yyyy/MM/dd`. An unknown type throws a `TypeException`. By default all the column types are string. If you need a special parsing function, see `set-parser`. See also [Clojask Types](clojask%20types.md). |

**Example**

```clojure
;; set data type of the column "Salary" to be double 
(set-type x "Salary" "double")
```

---

#### set-parser

A more flexible way to set type by specifying the customized parser.

| Argument    | Type              | Function                                                     | Remarks                                                      |
| ----------- | ----------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| `dataframe` | clojask.classes.DataFrame.DataFrame | The operated object                                          |                                                              |
| `column`    | String            | Target columns                                               | Should be existing columns within the dataframe              |
| `parser `   | function          | The parser function that will parse a string to other types (or even string) | The function should take only one argument, which is a string (from an Excel sheet it can also be a number, a date or `nil`). Values that go through a `group-by` or join on disk (the default) are written to a temporary file and read back: numbers, strings, `java.util.Date` and the values of `java.time` (`LocalDate`, `Instant`, ...) can be, as can anything else that prints as readable EDN. For other objects use `:in-memory true`. |

**Example**

```clojure
;; parse all the values in "Salary" with this function
(set-parser x "Salary" #(Double/parseDouble %))
```

---

#### set-formatter

Set how the values of a column, and the results of aggregating it, are written to the output.

| Argument    | Type              | Function                                                     | Remarks                                                      |
| ----------- | ----------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| `dataframe` | clojask.classes.DataFrame.DataFrame | The operated object                                          |                                                              |
| `column`    | String            | Target columns                                               | Should be existing columns within the dataframe              |
| `formatter` | function          | The formatter function that will format a data type (can be checked from the `print-df` function) to string for outputting | The function should take one argument, the value in its parsed type, and return a string. |

**Example**

```clojure
;; append "!" to every value of "Salary" in the output
(set-formatter x "Salary" #(str % "!"))
```

---

#### operate (In-place modification)

**In-place modification** on a single column

| Argument      | Type              | Function                      | Remarks                                                      |
| ------------- | ----------------- | ----------------------------- | ------------------------------------------------------------ |
| `dataframe`   | clojask.classes.DataFrame.DataFrame | The operated object           |                                                              |
| `operation`   | function          | Function to be applied lazily | The function should take only one argument which is the value of the below column. |
| `column name` | String            | Target columns                | Should be existing columns within the dataframe.             |

**Example**

```clojure
;; set data type as double
(set-type x "Salary" "double")
;; take the negative of the column "Salary"
(operate x - "Salary")
```

---

#### operate (Column generating)

Calculate the result and store in a new column. The function gets the original values, parsed by each column's type, even if an in-place `operate` changes one of those columns.

| Argument         | Type                            | Function                              | Remarks                                                      |
| ---------------- | ------------------------------- | ------------------------------------- | ------------------------------------------------------------ |
| `dataframe`      | clojask.classes.DataFrame.DataFrame               | The operated object                   |                                                              |
| `operation`      | function                        | Function that is to be applied lazily | Argument number should align with the number of column names below, ie *if operation functions takes two arguments, the length of column names should also be two, and in the same order that is passed to the function*. |
| `column name(s)` | String or collection of Strings | Target columns                        | Should be columns of the input, not ones made by `operate`.  |
| `new column`     | String                          | Resultant column                      | Should be a new column name; an existing one throws a `TypeException`. `set-type` and `set-parser` do not work on the new column, `set-formatter` does. |

**Example**

```clojure
(operate x str ["Employee" "EmployeeName"] "new")
;; concats the two columns into the "new" column
```

---

#### group-by

Group the dataframe by some specific columns (always used together with `aggregate`), or group the dataframe by function output(s)

| Argument       | Type                | Function                                | Remarks                                      |
| -------------- | ------------------- | --------------------------------------- | -------------------------------------------- |
| `dataframe`    | clojask.classes.DataFrame.DataFrame   | The operated object                     |                                              |
| `groupby-keys` | String / Collection | Group by columns (functions of columns) | Find the specification below                 |

**Example**

```clojure
;; group by one or more columns
(group-by x ["Department"])
(group-by x ["Department" "DepartmentName"])
```

**<p id="groupby-keys">Group-by Keys Specification</p>**

**Group-by Functions Specification**

- Take one argument
- Return type: int / double / string

**Pair group-by functions with group-by keys**

One general rule is to put the group-by function and its corresponding column name together.

**Examples**

```clojure
(defn rem10
  "Get the remainder of the num by 10"
  [num]
  (rem num 10))

(group-by x [rem10 "Salary"])
;; or
(group-by x [[rem10 "Salary"]])
```

If no group-by function, the column name can be alone.

```clojure
(group-by x "Salary")
;; or
(group-by x ["Salary"])
```

You can also group by the combination of keys. (Use the above two rules together)

```clojure
(group-by x [[rem10 "Salary"] "Department"])
;; or
(group-by x [[rem10 "Salary"] ["Department"]])
```

---

#### aggregate

Aggregate the dataframe(s) by applying some functions. The aggregation function will be applied to every column registered in sequence.

| Argument               | Type                           | Function                              | Remarks                                                      |
| ---------------------- | ------------------------------ | ------------------------------------- | ------------------------------------------------------------ |
| `dataframe`            | clojask.classes.DataFrame.DataFrame              | The operated object                   |                                                              |
| `aggregation function` | function                       | Function to be applied to each column | After `group-by`, a function of one argument, the whole column as a collection (see `clojask.api.gb-aggregate`). Without `group-by`, a reducer `[old-result new-value]` (see `clojask.api.aggregate`). The given functions of either namespace that keep a running value work in both places; see [Aggregation Functions](aggregation%20functions.md). |
| `column name(s)`       | String or collection of String | Aggregate columns                     | Should be existing columns within the dataframe              |
| [`new column`]         | String or collection of string | Resultant column                      | Should be new columns not in the dataframe, each with a name of its own; otherwise throws a `TypeException`. By default `function(column)`, such as `max(Salary)`; an anonymous function is called `fn`, so give two of them on the same column names of their own. |

**Example**

```clojure
(require '[clojask.api.gb-aggregate :as gb-agg])
(require '[clojask.api.aggregate :as agg])
;; aggregate without group, apply aggregation to the whole dataframe
(aggregate x agg/max "Salary")
;; get the max/min of the selected column(s) of each group
(group-by y "Department")
(aggregate y gb-agg/max ["Salary"] ["Salary-max"])
(aggregate y gb-agg/min ["Employee" "EmployeeName"] ["Employee-min" "EmployeeName-min"])
```

Custom functions can be made for aggregation. Please refer to [Aggregation Functions](aggregation%20functions.md) for additional details.

---

#### sort

**Immediately** sort the dataframe

| Argument           | Type                    | Function                 | Remarks                                                      |
| ------------------ | ----------------------- | ------------------------ | ------------------------------------------------------------ |
| `dataframe`        | clojask.classes.DataFrame.DataFrame       | The operated object      |                                                              |
| `trending list`    | Collection (seq vector) | Indicates the sort order | Example: ["+" "Salary" "-" "Employee"] means that sort the Salary in ascending order, if equal sort then by Employee in descending order. Sorts the rows of the input as they are read, so earlier lazy operations are ignored, except that a column with a type (`set-type`, `set-parser`) is compared by its parsed values. Rows with equal keys keep their order. The input can be any file or function that `dataframe` accepts, and larger than memory: sorted chunks go to temporary files under `.clojask/`, so the disk needs room for the data once more. |
| `output-directory` | String                  | The output path          | A delimited text file (not Excel), written like the output of `compute`. As with `compute`, an existing file is only replaced once the sort has succeeded. |

**Example**

```clojure
;; sort by "Salary" in ascending order
(sort x ["+" "Salary"] "path/output.csv")

;; sort a result: compute it into a file, then sort the dataframe that compute returns
(def result (compute x 8 "path/result.csv"))
(set-type result "Salary" "double") ;; to compare numbers, not text
(sort result ["-" "Salary"] "path/sorted.csv")
```

---

#### inner-join / left-join / right-join / outer-join

Inner / left / right / outer join two dataframes on specific columns

*Remarks:*

*The registered operations and filters (like `compute`) will be automatically pipelined. You could think of `join` as an operation that first computes the two dataframes then joins them together.*


| Argument          | Type                  | Function                                 | Remarks                                                      |
| ----------------- | --------------------- | ---------------------------------------- | ------------------------------------------------------------ |
| `dataframe a`     | clojask.classes.DataFrame.DataFrame     | The operated object                      |                                                              |
| `dataframe b`     | clojask.classes.DataFrame.DataFrame     | The operated object                      |                                                              |
| `a join keys`     | String / Collection   | The keys of a to be aligned              | Find the specification [here](#groupby-keys). A column that does not exist throws a `TypeException` |
| `b join keys`     | String / Collection   | The keys of b to be aligned              | Find the specification [here](#groupby-keys). A column that does not exist throws a `TypeException` |
| [`:col-prefix`]   | Collection of strings | Add to the front of the two column names | By default ["1" "2"]. For example, ["a" "b"], and the resultant dataframe will have headers "a_xxx" and "b_xxx" respectively |

**Example**

```clojure
(def x (dataframe "path/to/a"))
(def y (dataframe "path/to/b"))

(def z (inner-join x y ["col a 1" "col a 2"] ["col b 1" "col b 2"]))
(compute z 8 "path/to/output")
;; inner join x and y

(def z (left-join x y ["col a 1" "col a 2"] ["col b 1" "col b 2"]))
(compute z 8 "path/to/output")
;; left join x and y

(def z (right-join x y ["col a 1" "col a 2"] ["col b 1" "col b 2"]))
(compute z 8 "path/to/output")
;; right join x and y

(def z (outer-join x y ["col a 1" "col a 2"] ["col b 1" "col b 2"] :col-prefix ["a" "b"]))
(compute z 8 "path/to/output")
;; outer join x and y, with headers "a_xxx" and "b_xxx"
```

**Return**

A `clojask.classes.JoinedDataFrame.JoinedDataFrame`

Unlike `clojask.classes.DataFrame.DataFrame`, it only supports three operations:

  - `print-df` (shows the column names and types only)
  - `get-col-names`
  - `compute`

A `group-by` or `aggregate` on either dataframe is ignored in the join, with a message.

A join groups the rows of one dataframe by the join keys (the smaller one in an inner or outer join, the second one in a left or rolling join, the first in a right join) and, by default, keeps them in a temporary file. Its keys stay in memory, so with a key that hardly repeats, expect a few hundred bytes of heap per row of that dataframe. The rows that share one key need not fit in memory, except in an outer join or with `:in-memory true`. Where a left, right, rolling or outer join finds no match, the cells of the other dataframe are empty strings.

This means you cannot further apply complicated operations to a joined dataframe. An alternative is to first compute the result, then read it in as a new dataframe.

---

#### rolling-join-forward / rolling-join-backward

Rolling join two dataframes on columns. For each row of a, forward finds the largest b roll value not greater than a's; backward finds the smallest b roll value not smaller than a's. A missing roll value (`nil`) on either side matches nothing.

*You can refer to [here](https://www.r-bloggers.com/2016/06/understanding-data-table-rolling-joins/) for more details about rolling joins.*

| Argument          | Type                     | Function                                                     | Remarks                                                      |
| ----------------- | ------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ |
| `dataframe a`     | clojask.classes.DataFrame.DataFrame        | The operated object                                          |                                                              |
| `dataframe b`     | clojask.classes.DataFrame.DataFrame        | The operated object                                          |                                                              |
| `a join keys`     | String / Collection      | The column names of a to be aligned                          | Find the specification [here](#groupby-keys)                 |
| `b join keys`     | String / Collection      | The column names of b to be aligned                          | Find the specification [here](#groupby-keys)                 |
| `a roll key`      | String                   | The column name of a to be aligned                           | Will be compared with `b roll key` using function `compare`  |
| `b roll key`      | String                   | The column name of b to be aligned                           | Will be compared with `a roll key` using function `compare`  |
| [`:col-prefix`]   | Collection of strings    | Add to the front of the two column names                     | By default ["1" "2"]. For example, ["a" "b"], and the resultant dataframe will have headers "a_xxx" and "b_xxx" respectively |
| [`:limit`]        | Function (two arguments) | Another condition checked before actually joining the two rows | Called as `(limit a-value b-value)` on the two roll values, in both directions; return false to skip that b row. For example, sometimes we want to discard the join when the time gap between two rows are too large. So we can let this compare function return false to stop joining. |

**Example**

```clojure
(def x (dataframe "path/to/a"))
(def y (dataframe "path/to/b"))

(rolling-join-forward x y ["Employee"] ["Employee"] "Salary" "Salary")
(rolling-join-forward x y ["Employee"] ["Employee"] "Salary" "Salary" :limit (fn [a b] (if (> (- a b) 10) false true)))
;; if the salary of a - b exceeds 10, we will not join the two rows
```

**Return** (Same as inner-join)

A `clojask.classes.JoinedDataFrame.JoinedDataFrame`, with the same three operations.

---


#### enable-debug / disable-debug

Turn debug mode on or off. Normally each operation is tried on the first 100 rows when it is added, and rejected with an exception if it fails there; a failure further down only shows in `compute` (see its `exception` argument). With debug mode on, this check is skipped. Both take no arguments and print the new mode.

```clojure
(enable-debug)
(disable-debug)
```

---

#### compute

Compute the result. The pre-defined lazy operations will be executed in pipeline, ie the result of the previous operation becomes the argument of the next operation.

| Argument            | Type                                                         | Function                                                     | Remarks                                                      |
| ------------------- | ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ |
| `dataframe`         | clojask.classes.DataFrame.DataFrame / clojask.classes.JoinedDataFrame.JoinedDataFrame | The operated object                                          |                                                              |
| `num of workers`    | int                                                          | The number of worker threads (besides the thread that reads the input and the calling thread, which writes the output) | An integer from 1 to 8, for every kind of compute. |
| `output path`       | String / `nil`                                               | The path of the output file                                  | The format follows the extension: csv, tsv, tab, txt and dat are written as text, `.xlsx` as an Excel workbook with one sheet, `Sheet1` (built in memory, so the output must fit in memory; `.xls` is rejected). If the path already exists, will overwrite the file, but only once the computation has succeeded: until then the output goes to a temporary file next to it (the path followed by `.clojask-tmp`), which is deleted if `compute` fails. The folder must exist.<br>If `nil`, will store the output in memory as a vector of vectors, which represent each row, with the header row first unless `:header false`. See [example](https://github.com/clojure-finance/clojask-examples/blob/main/src/clojask_examples/in_memory.clj). |
| [`exception`]       | Boolean                                                      | Whether an exception during calculation will cause termination | By default `false`: a value that cannot be calculated becomes empty, and at the end `compute` prints one warning to `*err*` with the number of such values per column and the row, input and error of the first one. With `true`, the first exception stops `compute`. An exception in a filter, a formatter or an aggregation always stops it. A cell that does not fit its [type](clojask%20types.md) is not an exception: it becomes empty, with a warning of its own. Only the columns that the result needs are calculated. |
| [`order`]           | Boolean                                                      | Has no effect since 2.1                                      | Accepted so that existing calls keep working. Output rows are always in input order, except that group-by and outer joins write theirs group by group, in the order in which the groups first appear in the input. |
| [`output`]          | Function                                                     | Specify how to output a row vector to the output file        | Takes two arguments.<br />`writer` java.io.BufferedWriter<br />`rows` clojure.lang.PersistentVector (rows) of clojure.lang.PersistentVector (each row)<br />By default the cells of a row are joined with the separator, and a cell that contains the separator, a double quote or a line break is written in double quotes. |
| [`select`]          | String / Collection of strings                               | Chooses columns to select for the operation                  | Can only specify either of select and exclude. An unknown name throws a `TypeException`. |
| [`exclude`]         | String / Collection of strings                               | Chooses columns to be excluded for the operation             | Can only specify either of select and exclude. An unknown name throws a `TypeException`. |
| [`header`]          | Boolean / collection of strings                              | The first row of the output file                             | By default `true`, the column names. `false` writes no header row. A collection replaces the column names and should have one name per output column. |
| [`melt`]            | Function (one argument)                                      | Reorganize each resultant row                                | Should take each row as a collection and return a collection of collections (used by `clojask.extensions.reshape/melt`) |
| [`in-memory`]       | Boolean                                                      | Whether the computation should all be completed in memory    | If set to `true`, this affects the computation procedure of groupby-aggregation and joins. (A group-by that aggregates with nothing but `max`, `min`, `sum`, `count`, `mean`, `smallest3` and `largest3`, or functions made with `running-aggregate`, keeps only a running value per group either way.) By default these operations hold only a limited number of rows in memory (as text, at most 1/32 of the maximum heap size in characters, and never more than 32 million characters) and write the rest to a temporary file on disk, under `.clojask/` in the working directory, or in the directory that the system property `clojask.temp-dir` names (`-Dclojask.temp-dir=/some/dir`). With `true` they keep all groups in memory, **which will speed up the computation process**. **However, when the dataframe is larger than memory, this option should not be set to `true`.** Other operations are not affected because they natively do not require out-of-memory steps. |

**Return**

A `clojask.classes.DataFrame.DataFrame` read from the output file (read without a header if `:header false`; an `.xlsx` file is read with `read-excel`). / A vector of vectors, which represent each row (header row first unless `:header false`), if `output path` = `nil`.

**Example**

```clojure
(compute x 8 "output.csv" :exception true)
;; computes all the pre-registered operations

(compute x 8 "output.csv" :select "col a")
;; only select column a

(compute x 8 nil :in-memory true)
;; compute the dataframe in memory and store the dataframe also in memory

(compute x 8 "output.csv" :select ["col b" "col a"])
;; select two columns, column b and column a in order

(compute x 8 "output.csv" :exclude ["col b" "col a"])
;; select all columns except column b and column a, other columns are in order

(compute x 3 "output.csv" :output (fn [wtr rows] (doseq [row rows] (.write wtr (str (str/join ", " row) "\n")))))
;; separate each value in the row with ", "; separate each row by "\n"

(compute x 8 "output.csv" :melt (fn [row] (map #(conj (vec (take 2 row)) %) (take-last 2 row))))
;; each result row becomes two rows
;; [a b c d] => [[a b c] [a b d]]
```

