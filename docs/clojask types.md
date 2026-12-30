## Clojask Types

### Supported Types

string

int

double

date

datetime

A cell that is not a valid `int` or `double` becomes `nil`, an empty cell. So does a date without a pattern; with a pattern (`date:yyyy/MM/dd`), an empty cell stays empty, but any other cell that does not match the pattern is an error. A date that does not exist, such as `2020-02-31`, does not match.

At the end, `compute` prints a warning to `*err*` with the number of cells per column that became empty in this way, and the first one. Cells that were empty already are not counted. If other values are expected, such as `NA`, use `set-parser` with a function that returns `nil` for them: `(set-parser dataframe "col-name" parse-long)` reads the whole numbers of a text file without a warning.

Cells that are numbers or dates already, for example from an Excel sheet, are converted: a whole number becomes an `int`, any number a `double`, and a date stays the date it is.

### string

The default type for all columns

Class: ` java.lang.String`

#### Examples

```clojure
(set-type dataframe "col-name" "string")
```

### int

A whole number of up to 64 bits, from -9223372036854775808 to 9223372036854775807

Class: `java.lang.Long`

#### Examples

```clojure
(set-type dataframe "col-name" "int")
```

### double

Accepts floats and integers

Class: `java.lang.Double`

#### Examples

```clojure
(set-type dataframe "col-name" "double")
```

### date

Transform a date string (no time field)

Class: `java.util.Date` (default format string: `yyyy-MM-dd`)

#### Examples

```clojure
;; if the date looks like this 2020/11/12
(set-type dataframe "col-name" "date:yyyy/MM/dd")
```

### datetime

Transform a date-time string

Class: `java.util.Date` (default format string: `yyyy-MM-dd`, so give a pattern that includes the time fields)

#### Examples

```clojure
;; if the date looks like this 2020/11/12 12:12:36
(set-type dataframe "col-name" "datetime:yyyy/MM/dd HH:mm:ss")
```
