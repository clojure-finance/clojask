(ns clojask.engine
  "The thread-pool engine that runs every compute: one input, num-work
   identical workers and one output, all in this JVM. It replaced Onyx in
   clojask 2.1."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojask.api.gb-aggregate :as gb]
            [clojask.groupby :as groupby]
            [clojask.utils :as u])
  (:import [com.clojask.exception ExecutionException]
           [java.io StringWriter Writer]
           [java.util ArrayList HashMap]
           [java.util.concurrent ArrayBlockingQueue Callable ExecutorService
            Executors Future ThreadFactory TimeUnit]))

(defn- thread-factory
  "Daemon threads named prefix-1, prefix-2, ..., so a job that is never
   shut down cannot keep the JVM alive."
  [prefix]
  (let [n (atom 0)]
    (reify ThreadFactory
      (newThread [_ r]
        (doto (Thread. ^Runnable r (str prefix "-" (swap! n inc)))
          (.setDaemon true))))))

(defn- feed
  "Submit (work batch) to pool for every batch, in order, and put the
   futures on queue. batches is not held anywhere else, so a lazy input is
   not retained as it is consumed."
  [^ArrayBlockingQueue queue ^ExecutorService pool work batches]
  (doseq [batch batches]
    (.put queue (.submit pool ^Callable (fn [] (work batch))))))

(defn run
  "Run one job and return nil once every result has been handed to sink.

   open returns {:data batches :close f}, :close optional. A reader thread
   walks batches and submits (work batch) to a pool of num-work threads;
   the calling thread hands the results to sink in input order. At most
   2 * num-work + 2 batches are in flight. work must return realized data,
   otherwise the work moves to the calling thread.

   The first exception from open, the batches, work or sink is rethrown
   unwrapped, after the threads are stopped and the input is closed."
  [num-work open work sink]
  (let [pool (Executors/newFixedThreadPool num-work (thread-factory "clojask-worker"))
        reader-pool (Executors/newSingleThreadExecutor (thread-factory "clojask-reader"))
        queue (ArrayBlockingQueue. (* 2 num-work))
        end (Object.)]
    (try
      (.submit reader-pool
               ^Callable (fn []
                           (try
                             (let [{:keys [data close]} (open)]
                               (try
                                 (feed queue pool work data)
                                 (finally
                                   (when close (close)))))
                             (.put queue end)
                             ;; the calling thread has given up on the job
                             (catch InterruptedException _)
                             (catch Throwable t
                               (.put queue t)))))
      (loop []
        (let [item (.take queue)]
          (cond
            (identical? item end) nil
            (instance? Throwable item) (throw item)
            :else (do (sink (try
                              (.get ^Future item)
                              (catch java.util.concurrent.ExecutionException e
                                (throw (.getCause e)))))
                      (recur)))))
      (finally
        (.shutdownNow pool)
        (.shutdownNow reader-pool)
        ;; let the reader run its finally, so the input is closed on return
        (.awaitTermination reader-pool 10 TimeUnit/SECONDS)))))

(defn- stage-error
  [stage ^Throwable e]
  (ExecutionException. (format "[%s] (original error: %s)" stage (u/error-text e)) e))

(defn- note-problem
  "Add to problems, nil at first, one with column i of row, one of batch.
   kind is :failed (evaluating the column threw error) or :unparsed (its cell
   does not fit its type). Per kind, :counts has the number of problems per
   column, :first the first one, :row being its position in batch."
  [problems kind batch row i error]
  (-> (if (get problems kind)
        problems
        (assoc-in problems [kind :first]
                  {:row (count (take-while #(not (identical? row %)) batch))
                   :cells row
                   :column i
                   :error error}))
      (update-in [kind :counts i] (fnil inc 0))))

(defn- add-problems
  "problems, nil at first, with the new ones of a batch that rows-before rows
   came before."
  [problems new rows-before]
  (reduce-kv (fn [problems kind {:keys [counts] :as noted}]
               (if (get problems kind)
                 (update-in problems [kind :counts] #(merge-with + % counts))
                 (assoc problems kind (update-in noted [:first :row] + rows-before))))
             problems
             new))

(defn- watch-parsers
  "types with every lenient parser calling (unparsed i) when it cannot read a
   cell of its column i that is not blank."
  [types unparsed]
  (reduce-kv (fn [types i parser]
               (if (u/lenient-parsers parser)
                 (assoc types i (fn [cell]
                                  (let [value (parser cell)]
                                    (when (and (nil? value) (not (u/blank-cell? cell)))
                                      (unparsed i))
                                    value)))
                 types))
             types
             types))

(defn- row-worker
  "The work on one batch of rows: the columns at index of every row that
   passes the filters, evaluated and, if format? is true, formatted. Rows
   that fail a filter are dropped. A nil in index stands for a column that is
   not needed; its cells are nil. A filter sees the parsed input cells, and
   of a column that operate added its value.

   Where evaluating a cell throws, the cell is nil, and the ::problems in the
   metadata of the result tell (see note-problem); if exception is true, the
   work throws instead. The input cells that do not fit the type of their
   column are in ::problems too, each once, as far as they were needed."
  [df exception index format?]
  (let [col-info (:col-info df)
        operations (.getDesc col-info)
        types (.getType col-info)
        formats (.getFormatter col-info)
        filters (.getFilters (:row-info df))
        ;; the calculated columns that filters use: evaluated once per row
        calculated (into #{} (comp (mapcat second) (filter (u/calculated-columns operations))) filters)
        index (vec index)
        finish (if format?
                 (fn [i value] ((or (get formats i) str) value))
                 (fn [_ value] value))]
    (fn [batch]
      (let [problems (volatile! nil)
            current (volatile! nil) ;; the row being worked on
            unparsed (volatile! {}) ;; column -> the last row noted for it
            types (watch-parsers types
                                 (fn [i]
                                   (let [row @current]
                                     ;; a filter and several columns can parse the same cell
                                     (when-not (identical? row (get @unparsed i))
                                       (vswap! unparsed assoc i row)
                                       (vswap! problems note-problem :unparsed batch row i nil)))))
            evaluators (mapv #(u/evaluator types operations %)
                             (range (inc (reduce max -1 (keys operations)))))
            evaluate (fn [row i] ((nth evaluators i) row))
            value (if exception
                    evaluate
                    (fn [row i]
                      (try
                        (evaluate row i)
                        (catch Exception e
                          (vswap! problems note-problem :failed batch row i e)
                          nil))))
            seen (volatile! {}) ;; calculated column -> its value for the current row
            value (if (= #{} calculated)
                    value
                    (fn [row i]
                      (if (calculated i)
                        (let [found (get @seen i seen)]
                          (if (identical? found seen)
                            (let [result (value row i)]
                              (vswap! seen assoc i result)
                              result)
                            found))
                        (value row i))))
            passes? (u/filter-checker filters types calculated value)
            rows (into []
                       (keep (fn [row]
                               (vreset! current row)
                               (vreset! seen {})
                               (when (passes? row)
                                 (mapv (fn [i] (when i (finish i (value row i)))) index))))
                       batch)]
        (with-meta rows {::problems @problems})))))

(defn- row-batches
  "An open for run: the rows of df in batches of batch-size."
  [df batch-size]
  (fn []
    (let [{:keys [data close]} ((.getFunc df))]
      {:data (partition-all batch-size data) :close close})))

(defn- shorten
  [s]
  (if (< 200 (count s)) (str (subs s 0 200) "...") s))

(defn- warn
  "Print to *err* how many cells of df became nil because they do not fit the
   type of their column, or because evaluating them threw, and where and why
   the first of each kind did."
  [df {:keys [unparsed failed]}]
  (let [col-info (:col-info df)
        col-name (fn [i] (pr-str (get (.getIndexKey col-info) i)))
        total (fn [{:keys [counts]} noun]
                (let [n (reduce + (vals counts))]
                  (str n " " noun (when (not= 1 n) "s"))))
        by-column (fn [{:keys [counts]} note]
                    ;; the columns with the most problems
                    (let [listed (take 5 (sort-by (juxt (comp - val) key) counts))
                          others (- (count counts) (count listed))]
                      (str (str/join ", " (map (fn [[i n]] (str n " in " (col-name i) (note i))) listed))
                           (when (pos? others) (str " and more in " others " other column(s)")))))]
    (binding [*out* *err*]
      (when-let [{:keys [row cells column]} (:first unparsed)]
        (println (str "WARNING: " (total unparsed "cell")
                      " did not fit the type of the column and became empty: "
                      (by-column unparsed #(str " (" (u/lenient-parsers (get (.getType col-info) %)) ")"))
                      ". The first was " (shorten (pr-str (nth cells column)))
                      " in " (col-name column) ", data row " (inc row) ".")))
      (when-let [{:keys [row cells column error]} (:first failed)]
        ;; a row can be too short to have them all
        (let [inputs (mapv #(nth cells % nil) (first (get (.getDesc col-info) column)))]
          (println (str "WARNING: " (total failed "value")
                        " could not be calculated and became empty: "
                        (by-column failed (constantly nil))
                        ". The first was " (col-name column) " in data row " (inc row)
                        ", calculated from " (shorten (pr-str inputs))
                        " (error: " (shorten (u/error-text error)) ")."
                        " With :exception true, compute stops at the first error.")))))))

(defn- run-rows
  "run with the rows of df as the input and work a row-worker, followed by
   the warnings if there were problems, also when the job itself fails."
  [num-work batch-size df work sink]
  (let [problems (volatile! nil)
        rows-before (volatile! 0)] ;; the batches arrive here in input order
    (try
      (run num-work (row-batches df batch-size) work
           (fn [rows]
             (when-let [new (::problems (meta rows))]
               (vswap! problems add-problems new @rows-before))
             (vswap! rows-before + batch-size)
             (sink rows)))
      (finally
        (when @problems
          (warn df @problems))))))

(defn- prepare
  "(f), with a failure tagged as the preparing stage of stage."
  [stage f]
  (try
    (f)
    (catch Throwable e
      (throw (stage-error (str "preparing stage (" stage ")") e)))))

(defn- run-stage
  "(f), with a failure tagged as the run stage of stage. Group files hold
   printed rows, so a *print-length* set at the REPL must not cut them."
  [stage f]
  (try
    (binding [*print-length* nil *print-level* nil *print-readably* true]
      (f))
    (catch Throwable e
      (throw (stage-error (str "run stage (" stage ")") e)))))

(defn- written
  "[work sink] for a job that writes the rows of every result of work to wtr
   with out, a function of a writer and rows. If out may run in the workers
   (u/in-workers), they make the text and the calling thread, which every
   result passes through, only writes it; the metadata of the result stays."
  [out ^Writer wtr work]
  (if (u/in-workers? out)
    [(fn [input]
       (let [rows (work input)
             text (StringWriter.)]
         (out text rows)
         (with-meta [(.toString text)] (meta rows))))
     (fn [[^String text]]
       (.write wtr text))]
    [work
     (fn [rows]
       (out wtr rows))]))

(defn start-compute
  "Compute df into dist, appending after the header that dataframe/compute
   may have written. Output is always in input order."
  [num-work batch-size df dist exception index melt out]
  (let [rows (prepare "compute" #(row-worker df exception index true))
        work (if (identical? melt vector)
               rows
               (fn [batch]
                 (let [rows (rows batch)]
                   (with-meta (into [] (mapcat melt) rows) (meta rows)))))]
    (run-stage "compute"
               #(with-open [wtr (io/writer dist :append true)]
                  (let [[work sink] (written out wtr work)]
                    (run-rows num-work batch-size df work sink))))
    "success"))

(defn start-aggre-only
  "Fold the rows that pass the filters, in input order, through aggre-func,
   pairs of a function (see gb/reducer-runner) and a position in index, then
   append the result rows
   to dist: the aggregates at the positions in select, formatted like their
   columns."
  [num-work batch-size df dist exception aggre-func index select out]
  (let [work (prepare "aggregate" #(row-worker df exception index false))
        formatters (u/formatters-by-position (.getFormatter (:col-info df)) index)
        runners (mapv (comp gb/reducer-runner first) aggre-func)
        ;; the running value of each aggregate, none before the first row
        none (Object.)
        memo (volatile! (vec (repeat (count aggre-func) none)))]
    (run-stage "aggregate"
               (fn []
                 (run-rows num-work batch-size df work
                           (fn [rows]
                             (doseq [row rows]
                               (vreset! memo (mapv (fn [[_ i] runner prev]
                                                     (if (identical? prev none)
                                                       ((:first runner) (nth row i))
                                                       ((:step runner) prev (nth row i))))
                                                   aggre-func runners @memo)))))
                 ;; no rows: write an empty cell
                 (let [data (mapv (fn [[_ i] runner m]
                                    (if (identical? m none)
                                      [""]
                                      (let [m ((:result runner) m)]
                                        (mapv (or (get formatters i) str) (if (coll? m) m [m])))))
                                  aggre-func
                                  runners
                                  @memo)]
                   (when-not (apply = (map count data))
                     (throw (ExecutionException. "aggregation result is not of the same length")))
                   (with-open [wtr (io/writer dist :append true)]
                     (doseq [row (apply map vector data)]
                       (out wtr [(u/gets row select)]))))))
    "success"))

(defn- only
  "The index for a row-worker that evaluates just the columns in needed and
   leaves every column of df at its own position."
  [df needed]
  (map (set needed) (range (count (.getKeyIndex (:col-info df))))))

(defn start-groupby
  "Add every row that passes the filters to the group of its key, keeping the
   columns at groupby-index, formatted if format is true. dist is a
   clojask.groupby/Groups, or the path of a directory (ending in a slash) to
   fill with one file per group, named by the URL-safe Base64 of the key's
   EDN and holding one row of EDN per line; clojure-backtesting's
   clojask-script reads those."
  [num-work batch-size df dist groupby-keys groupby-index exception & {:keys [format] :or {format false}}]
  (let [col-info (:col-info df)
        formatter (.getFormatter col-info)
        needed (concat (map second groupby-keys) groupby-index)
        work (prepare "groupby" #(row-worker df exception (only df needed) false))
        fill (fn [groups]
               (run-rows num-work batch-size df work
                         (fn [rows]
                           (doseq [row rows]
                             (groupby/add-row groups
                                              (groupby/group-key row groupby-keys)
                                              (if format
                                                (u/gets-format row groupby-index formatter)
                                                (u/gets row groupby-index)))))))]
    (run-stage "groupby"
               (if (string? dist)
                 #(let [groups (groupby/make-groups false)]
                    (try
                      (fill groups)
                      (groupby/write-group-files groups (fn [key] (str dist (u/encode-str (str (groupby/key-values key))))))
                      (finally
                        (groupby/delete-groups groups))))
                 #(fill dist)))
    "success"))

(defn- key-formatter
  "A function from a group's key to its cells in a result row."
  [df]
  (let [groupby-index (mapv second (.getGroupbyKeys (:row-info df)))
        key-format (u/formatters-by-position (.getFormatter (:col-info df)) groupby-index)
        key-index (range (count groupby-index))]
    (fn [key]
      (u/gets-format (groupby/key-values key) key-index key-format))))

(defn- result-rows
  "The result rows of one group: pre, the cells of its key, followed by the
   aggregates and reordered by index. An aggregate in values is one value or
   a collection of them, a row each; it is formatted by the function at its
   position in formats, str if that is nil."
  [pre values formats index]
  (let [columns (mapv (fn [value format]
                        (mapv (or format str) (if (coll? value) value [value])))
                      values
                      formats)]
    (cond
      (= columns []) [(u/gets pre index)]
      (apply not= (map count columns)) (throw (Exception. "aggregation result is not of the same length"))
      :else (mapv (fn [row] (u/gets (into pre row) index)) (apply map vector columns)))))

(defn- columns-of
  "The cells of rows, which have n each, by column: n vectors. One pass, so
   lazy rows are never in memory together."
  [rows n]
  (mapv persistent!
        (reduce (fn [columns row] (mapv conj! columns row))
                (vec (repeatedly n #(transient [])))
                rows)))

(defn- group-worker
  "The work on one group of a group-aggregate, given its key: the group's
   result rows (see result-rows). An aggregate function gets the values of
   its column in a vector."
  [df aggre-funcs index formatters groups]
  (let [key-cells (key-formatter df)
        ;; the groups hold the columns that the aggregates need, and no others
        n (if (seq aggre-funcs) (inc (apply max (map second aggre-funcs))) 0)
        formats (mapv (fn [[_ i]] (get formatters i)) aggre-funcs)]
    (fn [key]
      (let [columns (when (pos? n)
                      (columns-of (groupby/lazy-group-rows groups key) n))]
        (result-rows (key-cells key)
                     (map (fn [[func i]] ((gb/of-values func) (nth columns i))) aggre-funcs)
                     formats
                     index)))))

(defn start-running-aggre
  "Group-by and aggregate in one pass over the rows that pass the filters,
   for aggregates that only need a running value per group: aggre-func has
   pairs of a function with a gb/runner and the index of its column. No rows are
   kept, only the keys and those values. Appends the result rows to dist, in
   the order of the groups, as start-groupby and start-aggre would."
  [num-work batch-size df dist exception groupby-keys aggre-func index out]
  (let [needed (concat (map second groupby-keys) (map second aggre-func))
        work (prepare "groupby" #(row-worker df exception (only df needed) false))
        key-cells (key-formatter df)
        runners (mapv (comp gb/runner first) aggre-func)
        columns (mapv second aggre-func)
        formats (mapv (.getFormatter (:col-info df)) columns)
        n (count runners)
        ;; arrays, so that a row costs no lookups of what to do with it
        ^objects firsts (object-array (map :first runners))
        ^objects steps (object-array (map :step runners))
        ^ints cells (int-array columns)
        states (HashMap.)
        ordered (ArrayList.)
        add (fn [row]
              (let [key (groupby/group-key row groupby-keys)]
                (if-let [^objects state (.get states key)]
                  (dotimes [j n]
                    (aset state j ((aget steps j) (aget state j) (nth row (aget cells j)))))
                  (let [state (object-array n)]
                    (dotimes [j n]
                      (aset state j ((aget firsts j) (nth row (aget cells j)))))
                    (.put states key state)
                    (.add ordered key)))))
        result (fn [key]
                 (result-rows (key-cells key)
                              (map (fn [runner value] ((:result runner) value)) runners (.get states key))
                              formats
                              index))
        ;; what an aggregate threw, to tell it from a failure in the rows
        aggregating (volatile! nil)]
    (try
      (run-rows num-work batch-size df work
                (fn [rows]
                  (try
                    (run! add rows)
                    (catch Throwable e
                      (vreset! aggregating e)
                      (throw e)))))
      (catch Throwable e
        (throw (stage-error (if (identical? e @aggregating) "run stage (groupby aggregate)" "run stage (groupby)") e))))
    (run-stage "groupby aggregate"
               #(with-open [wtr (io/writer dist :append true)]
                  (doseq [keys (partition-all batch-size ordered)]
                    (out wtr (into [] (mapcat result) keys)))))
    "success"))

(defn start-aggre
  "Aggregate every group of groups on the pool and append the result rows
   to dist, in the order of the groups."
  [num-work df groups dist aggre-func index formatter out]
  (let [work (prepare "groupby aggregate" #(group-worker df aggre-func index formatter groups))]
    (run-stage "groupby aggregate"
               #(with-open [wtr (io/writer dist :append true)]
                  (let [[work sink] (written out wtr work)]
                    (run num-work (fn [] {:data (groupby/group-keys groups)}) work sink))))
    "success"))

(defn start-join
  "Append to dist the rows that (joined row) returns for every row of a that
   passes the filters, in a's order. joined finds every column of a at its
   own position, but only those in needed have their values."
  [num-work batch-size a dist exception needed joined out]
  (let [work (prepare "join" #(row-worker a exception (only a needed) false))]
    (run-stage "join"
               #(with-open [wtr (io/writer dist :append true)]
                  (run-rows num-work batch-size a work
                            (fn [rows]
                              (doseq [row rows]
                                (when-let [rows (seq (joined row))]
                                  (out wtr rows)))))))
    "success"))

(defn start-outer
  "Append to dist every group of a joined to b's group with the same key,
   then every group of b that had none. The rows of a have a-count columns,
   those of b b-count; a result row is both, reordered by write-index. The
   cells of a missing side are empty strings, as in join/joined-rows."
  [num-work a-groups b-groups dist a-count b-count write-index out]
  (let [a-nil [(vec (repeat a-count ""))]
        b-nil [(vec (repeat b-count ""))]
        joined (fn [a-rows b-rows]
                 (vec (for [a-row a-rows b-row b-rows]
                        (u/gets (into a-row b-row) write-index))))
        in-a? (set (groupby/group-keys a-groups))]
    (run-stage "outer join"
               #(with-open [wtr (io/writer dist :append true)]
                  (let [[matched sink] (written out wtr
                                                (fn [key]
                                                  (joined (groupby/group-rows a-groups key)
                                                          (or (groupby/group-rows b-groups key) b-nil))))
                        [b-only _] (written out wtr
                                            (fn [key]
                                              (joined a-nil (groupby/group-rows b-groups key))))]
                    (run num-work (fn [] {:data (groupby/group-keys a-groups)}) matched sink)
                    (run num-work (fn [] {:data (remove in-a? (groupby/group-keys b-groups))}) b-only sink))))
    "success"))
