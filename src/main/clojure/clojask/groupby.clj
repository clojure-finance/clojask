(ns clojask.groupby
  "Rows grouped by key, for group-by and joins: in memory or in temporary
   files."
  (:require [clojure.java.io :as io]
            [clojask.utils :as u])
  (:import [java.io BufferedOutputStream BufferedReader DataOutputStream
            EOFException RandomAccessFile StringReader]
           [java.nio ByteBuffer]
           [java.nio.channels Channels FileChannel]
           [java.nio.charset StandardCharsets]
           [java.util ArrayList HashMap Iterator LinkedHashMap Map$Entry]))

(defprotocol Groups
  "One thread adds every row; after that any thread may read."
  (add-row [groups key row] "Append row, a vector, to the group of key.")
  (group-keys [groups] "The keys, in the order in which they first came up.")
  (group-rows [groups key] "The rows of the group of key, nil if there is none.")
  (lazy-group-rows [groups key] "The rows of the group of key as a sequence that is read as it is walked, so they need not be in memory together.")
  (delete-groups [groups] "Delete the temporary files, if any."))

(defn- group-of
  "What groups holds for key; the first time it is (create) and key is added
   to ordered. A join on a key that few rows share has about as many groups
   as rows, which is why groups is a java.util.HashMap: a persistent map took
   a third of the time of filling it."
  [^HashMap groups ^ArrayList ordered key create]
  (or (.get groups key)
      (let [group (create)]
        (.put groups key group)
        (.add ordered key)
        group)))

(deftype MemoryGroups [^HashMap groups ordered]
  Groups
  (add-row [_ key row]
    (.add ^ArrayList (group-of groups ordered key #(ArrayList.)) row))
  (group-keys [_] (seq ordered))
  (group-rows [_ key] (.get groups key))
  (lazy-group-rows [_ key] (seq (.get groups key)))
  (delete-groups [_]))

;; FileGroups collects rows as lines of EDN in memory and, whenever there are
;; too many, appends them all to one file, a chunk per group. A chunk starts
;; with the offset and length of the group's previous chunk, so only the last
;; one has to be remembered: the heap holds the keys and a bounded number of
;; rows, and no file has to be opened per group or row.

(def ^:private max-pending
  "How many characters of rows one FileGroups may hold in memory."
  (min (* 32 1024 1024) (quot (.maxMemory (Runtime/getRuntime)) 32)))

(def ^:private header-size
  "The bytes before the rows of a chunk: a long and an int."
  12)

;; A row goes to the file as the line that (str row) makes. Most cells are
;; strings and numbers, which are written here directly; printing them through
;; print-method took a third of the time of a join with as many groups as rows.

(defn- append-string
  "Append s to line as pr prints it."
  [^StringBuilder line ^String s]
  (.append line \")
  (dotimes [i (.length s)]
    (let [c (.charAt s i)]
      (case c
        \" (.append line "\\\"")
        \\ (.append line "\\\\")
        \newline (.append line "\\n")
        \tab (.append line "\\t")
        \return (.append line "\\r")
        \formfeed (.append line "\\f")
        \backspace (.append line "\\b")
        (.append line c))))
  (.append line \"))

(defn append-row
  "Append to line what (str row) gives for row, a vector, and a newline."
  [^StringBuilder line row]
  (.append line \[)
  (reduce (fn [first? cell]
            (when-not first?
              (.append line \space))
            (cond
              (string? cell) (append-string line cell)
              (nil? cell) (.append line "nil")
              (instance? Long cell) (.append line (.longValue ^Long cell))
              (instance? Double cell) (let [d (.doubleValue ^Double cell)]
                                        (if (or (Double/isNaN d) (Double/isInfinite d))
                                          (.append line (pr-str cell))
                                          (.append line d)))
              :else (.append line (pr-str cell)))
            false)
          true
          row)
  (.append line "]\n"))

;; pending is a StringBuilder with the rows that are not in the file yet, last-chunk
;; a long array with the offset, -1 for none, and the length of the last chunk,
;; and then the bytes of all the group's rows in the file
(deftype FileGroup [^StringBuilder pending ^longs last-chunk])

(defn- write-pending
  "Append the pending rows of every group in unwritten to the file."
  [^FileChannel channel ^ArrayList unwritten]
  (let [out (DataOutputStream. (BufferedOutputStream. (Channels/newOutputStream channel) 65536))]
    (reduce (fn [offset ^FileGroup group]
              (let [^StringBuilder pending (.pending group)
                    ^longs last-chunk (.last-chunk group)
                    rows (.getBytes (.toString pending) StandardCharsets/UTF_8)]
                (.writeLong out (aget last-chunk 0))
                (.writeInt out (int (aget last-chunk 1)))
                (.write out rows)
                (aset last-chunk 0 (long offset))
                (aset last-chunk 1 (long (alength rows)))
                (aset last-chunk 2 (+ (aget last-chunk 2) (alength rows)))
                (.setLength pending 0)
                (.trimToSize pending)
                (+ offset header-size (alength rows))))
            (.position channel)
            unwritten)
    (.flush out)
    (.clear unwritten)))

(defn- read-chunk
  "The size bytes at offset. Leaves the position of channel alone, so
   several threads can read at once."
  ^ByteBuffer [^FileChannel channel offset size]
  (let [buffer (ByteBuffer/allocate size)]
    (while (.hasRemaining buffer)
      (when (neg? (.read channel buffer (+ (long offset) (.position buffer))))
        (throw (EOFException. "a temporary group file is too short"))))
    (.flip buffer)))

(defn- group-text
  "The rows of group as strings of one or more lines, in order."
  [channel ^FileGroup group]
  (let [^longs last-chunk (.last-chunk group)]
    (loop [offset (aget last-chunk 0)
           length (aget last-chunk 1)
           text (list (str (.pending group)))]
      (if (neg? offset)
        text
        (let [chunk (read-chunk channel offset (+ header-size length))
              previous-offset (.getLong chunk)
              previous-length (.getInt chunk)]
          (recur previous-offset
                 (long previous-length)
                 (conj text (String. (.array chunk) (int header-size) (int length) StandardCharsets/UTF_8))))))))

(defn- chunk-positions
  "The [offset length] of every chunk of group in the file, in order."
  [channel ^FileGroup group]
  (let [^longs last-chunk (.last-chunk group)]
    (loop [offset (aget last-chunk 0)
           length (aget last-chunk 1)
           positions ()]
      (if (neg? offset)
        positions
        (let [header (read-chunk channel offset header-size)]
          (recur (.getLong header)
                 (long (.getInt header))
                 (conj positions [offset length])))))))

(defn- read-object
  "The value that printed as #object[class hash text], for the classes of
   java.time, whose text can be parsed back."
  [[class-name _ text :as printed]]
  (let [class (when (and (symbol? class-name) (.startsWith (name class-name) "java.time.") (string? text))
                (try (Class/forName (name class-name)) (catch ClassNotFoundException _ nil)))]
    (cond
      (nil? class) (throw (ex-info (str "A value of class " class-name " cannot be read back from a temporary file"
                                        " (only what prints as readable EDN and the values of java.time can)."
                                        " Compute with :in-memory true, or keep such values out of the grouped rows.")
                                   {:printed printed}))
      (.isEnum class) (Enum/valueOf class text)
      :else (clojure.lang.Reflector/invokeStaticMethod class "parse" (object-array [text])))))

(defn- plain-number
  "The long or double that the reader would make of the characters of line
   from start to end, or nil if they are anything else, or not plainly one."
  [^String line ^long start ^long end]
  (let [from (if (= \- (.charAt line start)) (inc start) start)
        digits (- end from)]
    (when (pos? digits)
      (loop [i from
             decimal? false]
        (if (= i end)
          (cond
            decimal? (try (Double/parseDouble (.substring line start end)) (catch NumberFormatException _ nil))
            (and (<= digits 18) (or (= 1 digits) (not= \0 (.charAt line from)))) (Long/parseLong (.substring line start end)))
          (let [c (.charAt line i)]
            (cond
              (Character/isDigit c) (recur (inc i) decimal?)
              ;; what Double/toString writes: 1.5, 1.0E10, 2.5E-7
              (and (> i from) (or (= \. c) (= \E c) (and (= \- c) (= \E (.charAt line (dec i)))))) (recur (inc i) true))))))))

(defn- read-plain-row
  "The row that append-row wrote as line, if it has only strings, nils,
   booleans, longs and doubles; nil if the reader has to read it."
  [^String line]
  (let [n (.length line)
        text (StringBuilder.)]
    (when (and (<= 2 n) (= \[ (.charAt line 0)) (= \] (.charAt line (dec n))))
      (loop [i 1
             row (transient [])]
        (cond
          (>= i (dec n)) (persistent! row)
          (= \space (.charAt line i)) (recur (inc i) row)
          (= \" (.charAt line i))
          (do (.setLength text 0)
              (let [end (loop [j (inc i)]
                          (when (< j (dec n))
                            (let [c (.charAt line j)]
                              (cond
                                (= \" c) j
                                (= \\ c) (when-let [c (case (.charAt line (inc j))
                                                         \" \" \\ \\ \n \newline \t \tab
                                                         \r \return \f \formfeed \b \backspace nil)]
                                            (.append text (char c))
                                            (recur (+ j 2)))
                                :else (do (.append text c)
                                          (recur (inc j)))))))]
                (when end
                  (recur (inc (long end)) (conj! row (.toString text))))))
          :else
          (let [end (long (or (clojure.string/index-of line " " i) (dec n)))
                value (case (.substring line i end)
                        "nil" ::nil
                        "true" true
                        "false" false
                        (plain-number line i end))]
            (when (some? value)
              (recur end (conj! row (when-not (identical? ::nil value) value))))))))))

(defn read-row
  "The row that was printed as line. Unlike read-string, it also reads the
   values of java.time (LocalDate, Instant, Duration, ...)."
  [line]
  (or (read-plain-row line)
      (binding [*data-readers* (assoc *data-readers* 'object read-object)]
        (read-string line))))

(defn- read-rows
  "rows with the rows in text, lines that all end in a newline. A group of
   one row is the common case of a join, so no reader is made for it: the
   buffer of a BufferedReader per lookup cost more than the lookup."
  [rows ^String text]
  (let [n (.length text)]
    (loop [start 0
           rows rows]
      (if (< start n)
        (let [end (.indexOf text (int \newline) (int start))
              end (if (neg? end) n end)]
          (recur (inc end) (conj rows (read-row (.substring text start end)))))
        rows))))

(defn- lazy-rows
  "The rows in lines, then those in the chunks at positions and in pending,
   the text of the last rows. A chunk is read when its first row is asked
   for, so one chunk at a time is in memory if the rows are not held on to."
  [channel lines positions pending]
  (lazy-seq
   (if-let [lines (seq lines)]
     (cons (read-row (first lines)) (lazy-rows channel (rest lines) positions pending))
     (let [text (if-let [[offset length] (first positions)]
                  (String. (.array (read-chunk channel (+ header-size (long offset)) length)) StandardCharsets/UTF_8)
                  pending)]
       (when text
         (lazy-rows channel (line-seq (BufferedReader. (StringReader. text))) (rest positions)
                    (when (seq positions) pending)))))))

(deftype FileGroups [^HashMap groups ordered dir ^FileChannel channel ^ArrayList unwritten
                     ^StringBuilder line ;; the row being added
                     ^:unsynchronized-mutable ^long pending-count]
  Groups
  (add-row [_ key row]
    (let [^FileGroup group (group-of groups ordered key #(FileGroup. (StringBuilder. 0) (long-array [-1 0 0])))
          ^StringBuilder pending (.pending group)]
      (.setLength line 0)
      (append-row line row)
      (when (zero? (.length pending))
        (.add unwritten group))
      (.append pending line)
      (set! pending-count (+ pending-count (.length line)))
      (when (> pending-count (long max-pending))
        (write-pending channel unwritten)
        (set! pending-count 0))))
  (group-keys [_] (seq ordered))
  (group-rows [_ key]
    (when-let [group (.get groups key)]
      (reduce read-rows [] (group-text channel group))))
  (lazy-group-rows [_ key]
    (when-let [^FileGroup group (.get groups key)]
      (lazy-rows channel nil (chunk-positions channel group) (str (.pending group)))))
  (delete-groups [_]
    (.close channel)
    (u/delete-temp-dir dir)))

(defn- make-file-groups
  []
  (let [dir (u/make-temp-dir)
        channel (.getChannel (RandomAccessFile. (str dir "groups") "rw"))]
    (FileGroups. (HashMap.) (ArrayList.) dir channel (ArrayList.) (StringBuilder.) 0)))

(defn make-groups
  [in-memory]
  (if in-memory
    (MemoryGroups. (HashMap.) (ArrayList.))
    (make-file-groups)))

(def ^:private max-remembered
  "How many cells of groups one remembering may hold."
  (quot (.maxMemory (Runtime/getRuntime)) 1024))

(defn- cell-count
  [rows]
  (* (count rows) (max 1 (count (first rows)))))

(def ^:private max-whole
  "How many bytes of rows a group in a file may have for a join to read it
   as a whole; parsed, they take several times that."
  (quot (.maxMemory (Runtime/getRuntime)) 64))

(defn- text-size
  "About how many bytes the rows of the group of key take as text; 0 if
   there is no such group."
  [^FileGroups groups key]
  (if-let [^FileGroup group (.get ^HashMap (.groups groups) key)]
    (+ (aget ^longs (.last-chunk group) 2) (.length ^StringBuilder (.pending group)))
    0))

(defn remembering
  "A function from a key to the rows of its group in groups, like group-rows,
   for the use of one thread. Reading a group from a FileGroups means parsing
   its rows, so the function keeps the groups it was asked for last, as long
   as they have no more than max-remembered cells together. A group of more
   than max-whole bytes comes as lazy-group-rows instead, every time, so
   that it need not fit in memory; do not hold on to its rows."
  [groups]
  (if (instance? MemoryGroups groups)
    #(group-rows groups %)
    (let [remembered (LinkedHashMap. 16 0.75 true) ;; least recently used first
          cells (volatile! 0)
          limit (long max-remembered)]
      (fn [key]
        (or (.get remembered key)
            (when (> (long (text-size groups key)) (long max-whole))
              (lazy-group-rows groups key))
            (let [rows (group-rows groups key)
                  size (cell-count rows)]
              (when (and rows (<= size (quot limit 4)))
                (.put remembered key rows)
                (vswap! cells + size)
                (let [^Iterator eldest (.iterator (.entrySet remembered))]
                  (while (> (long @cells) limit)
                    (vswap! cells - (cell-count (.getValue ^Map$Entry (.next eldest))))
                    (.remove eldest))))
              rows))))))

(defn write-group-files
  "Append the rows of every group of groups, a FileGroups, to a file of its
   own, one row of EDN per line. (path key) is where."
  [^FileGroups groups path]
  (doseq [key (group-keys groups)]
    (with-open [wtr (io/writer (path key) :append true)]
      (doseq [^String text (group-text (.channel groups) (.get ^HashMap (.groups groups) key))]
        (.write wtr text)))))

(defn group-key
  "The key of row: for each [func index] of key-columns the cell at index,
   passed through func unless that is nil. NaN, which does not equal
   itself, becomes ::nan, and a whole number of another class a long."
  [row key-columns]
  (mapv (fn [[func index]]
          (let [cell (nth row index)
                value (if func (func cell) cell)]
            (cond
              (not (number? value)) value
              (instance? Long value) value
              (float? value) (if (Double/isNaN (double value)) ::nan value)
              ;; the groups are in a java.util.HashMap, where an Integer is
              ;; not the Long of the same value
              (and (integer? value) (<= Long/MIN_VALUE value Long/MAX_VALUE)) (long value)
              :else value)))
        key-columns))

(defn key-values
  "The values in a key made by group-key."
  [key]
  (mapv #(if (= ::nan %) Double/NaN %) key))
