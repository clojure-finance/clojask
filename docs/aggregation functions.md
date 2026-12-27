### Aggregation Functions

In Clojask, you can aggregate on the whole dataframe, or on the group-by dataframe. We call the first case "simple aggregation" and the second "group-by aggregation". Some given functions for simple aggregation are defined in namespace `clojask.api.aggregate`, and the given functions for group-by aggregation are defined in namespace `clojask.api.gb-aggregate`.

You need not keep the two apart: the given functions of `clojask.api.aggregate` also work in a group-by, and those of `clojask.api.gb-aggregate` that keep a running value (`max`, `min`, `sum`, `count`, `mean`, `smallest3`, `largest3`, and what you make with `running-aggregate`) also aggregate a whole dataframe. So `(aggregate x gb-agg/mean "Salary")` without a `group-by` is the mean of the column. The functions that need all the values at once, such as `median`, `sd` and `mode`, are for a group-by only.

Below is the full list of given functions for the two types.

A missing value (`nil`) counts as the smallest for the functions that compare or sort, so `min` of a column with missing values is empty and `median` is too low. `sum`, `mean`, `sd` and `skew` throw an exception on one. Filter such rows out first.

Results are written with the formatter of their column (see `set-type` and `set-formatter`), so the `max` of a date column looks like the dates in it. That includes `count`, so count a column without a formatter of your own.

#### `clojask.api.aggregate`:

`max` / `min`: Find the max / min value (use `clojure.core/compare` as the comparator)

`sum` / `count`: Sum / count the values

`smallest3` / `largest3`: The three smallest / largest values

`smallestk` / `largestk`: The k smallest / largest values; they take k as a third argument, so wrap them, e.g. `#(agg/largestk %1 %2 5)`

#### `clojask.api.gb-aggregate`:

`max` / `min`: Find the max / min value (use `clojure.core/compare` as the comparator)

`sum` / `count`: Sum / count the values

`mean` / `median`: Arithmetic mean / median, as doubles

`mode`: The most frequent values

`sd`: Sample standard deviation, as a double

`skew`: Pearson's second skewness coefficient; NaN when all values are equal

`smallest3` / `largest3`: The three smallest / largest values

`smallestk` / `largestk`: The k smallest / largest values; they take k as a second argument, so wrap them, e.g. `#(gb-agg/largestk % 5)`

A group-by that uses only `max`, `min`, `sum`, `count`, `mean`, `smallest3` and `largest3` (of either namespace) keeps one running value per group and aggregate, not the rows: its groups may be larger than memory, and it writes no temporary files. Any other function, also one of these wrapped in a function of your own (as `smallestk` and `largestk` have to be), gets all the values of its group at once, unless it was made with `running-aggregate` (below).

Besides these given functions, you are also welcome to define your own.

#### How to define group-by aggregation functions?

This is the template:

```clojure
(defn gb-aggre-template
  [col]  ;; take only one argument which is the aggregation column in the format of vector
  ;; ... your implementation
  result    ;; return one variable (could be int / double / string / collection of above)
  )
```

Basically, the function should take one argument only, which is the full aggregation column. ***Here we simply assume this column should be smaller than memory!***

You may find many built-in functions in Clojure also fulfilling this requirement, for example `count`, and the many functions constructed from [`reduce`](https://clojuredocs.org/clojure.core/reduce).

#### How to define group-by aggregation functions that keep no rows?

If your aggregate only needs a value that it updates with every row of the group, as a sum or a maximum does, make it with `running-aggregate`. A group-by whose aggregates are all of this kind (the given ones listed above included) keeps that value per group and not the rows, so it is faster, its groups may be larger than memory, and it writes no temporary files.

```clojure
(gb-agg/running-aggregate
 {:first  (fn [x] ...)        ;; optional: the value after the group's first row, by default x itself
  :step   (fn [value x] ...)  ;; the value after another row
  :result (fn [value] ...)})  ;; optional: the aggregate, by default the value itself
```

For example:

```clojure
;; the product of a group
(def product (gb-agg/running-aggregate {:step *}))

;; the difference between its largest and smallest value
(def spread
  (gb-agg/running-aggregate
   {:first  (fn [x] [x x])
    :step   (fn [[low high] x] [(min low x) (max high x)])
    :result (fn [[low high]] (- high low))}))

(aggregate x spread "Salary" "salary-spread")
```

Give the new column a name, as above; otherwise it is called `fn(Salary)`. Together with an aggregate that needs all the values of its group, such as `median`, these functions work too, as functions of those values. Without a `group-by` they aggregate the whole dataframe.

#### How to define simple aggregation functions?

A function made with `running-aggregate` (above) is one. The older form is a function of the result so far and the next value; this is its template:

```clojure
(defn aggre-template
  [old-result new-value]
  ;; old-result: the value of the result for the previous aggre-template
  ;; new-value: the value for the column on the current row
  ;; ... your implementation
  new-result   ;; return the new result, and this will be passed as old-result for the next aggre-template
  )
```

**Notes:**

1. The old-result for the first `aggre-template` is `clojask.api.aggregate/start`. So your function must be able to deal with cases when the first argument is `clojask.api.aggregate/start`.
2. Your function should be self-sustainable, meaning that the result of `aggre-template` should be safe as the input for `aggre-template`.
   1. To better understand this template, you may refer to the documentation of [`reduce`](https://clojuredocs.org/clojure.core/reduce), the `aggre-template` should be able to use in `reduce`.
3. If the dataframe has no rows, the result is an empty cell.

