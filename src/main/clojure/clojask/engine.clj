(ns clojask.engine
  "The thread-pool engine that runs every compute: one input, num-work
   identical workers and one output, all in this JVM. It replaced Onyx in
   clojask 2.1."
  (:require [clojure.java.io :as io]
            [clojask.api.aggregate :refer [start]]
            [clojask.groupby :as groupby]
            [clojask.utils :as u])
  (:import [com.clojask.exception ExecutionException]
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

(defn- row-worker
  "The work on one batch of rows: the columns at index of every row that
   passes the filters, evaluated and, if format? is true, formatted. Rows
   that fail a filter are dropped."
  [df exception index format?]
  (let [col-info (:col-info df)
        operations (.getDesc col-info)
        types (.getType col-info)
        formats (.getFormatter col-info)
        filters (.getFilters (:row-info df))
        index (vec index)
        eval-res (if exception u/eval-res u/eval-res-ne)
        value (if format?
                (fn [row i] ((or (get formats i) str) (eval-res row types formats operations i)))
                (fn [row i] (eval-res row types formats operations i)))]
    (fn [batch]
      (into []
            (keep (fn [row]
                    (when (u/filter-check filters types row)
                      (mapv (fn [i] (value row i)) index))))
            batch))))

(defn- row-batches
  "An open for run: the rows of df in batches of batch-size."
  [df batch-size]
  (fn []
    (let [{:keys [data close]} ((.getFunc df))]
      {:data (partition-all batch-size data) :close close})))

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

(defn start-compute
  "Compute df into dist, appending after the header that DataFrame.compute
   may have written. Output is always in input order."
  [num-work batch-size df dist exception index melt out]
  (let [work (prepare "compute" #(row-worker df exception index true))]
    (run-stage "compute"
               #(with-open [wtr (io/writer dist :append true)]
                  (run num-work (row-batches df batch-size) work
                       (fn [rows]
                         (doseq [row rows]
                           (out wtr (melt row)))))))
    "success"))

(defn start-aggre-only
  "Fold the rows that pass the filters, in input order, through aggre-func,
   pairs of a function and a position in index, then append the result rows
   to dist: the aggregates at the positions in select."
  [num-work batch-size df dist exception aggre-func index select out]
  (let [work (prepare "aggregate" #(row-worker df exception index false))
        memo (volatile! (vec (repeat (count aggre-func) start)))]
    (run-stage "aggregate"
               (fn []
                 (run num-work (row-batches df batch-size) work
                      (fn [rows]
                        (doseq [row rows]
                          (vreset! memo (mapv (fn [[f i] prev] (f prev (nth row i))) aggre-func @memo)))))
                 ;; a memo still holding the start sentinel saw no rows: write an empty cell
                 (let [data (mapv (fn [m] (cond (identical? m start) [nil] (coll? m) m :else [m])) @memo)]
                   (when-not (apply = (map count data))
                     (throw (ExecutionException. "aggregation result is not of the same length")))
                   (with-open [wtr (io/writer dist :append true)]
                     (doseq [row (apply map vector data)]
                       (out wtr [(u/gets row select)]))))))
    "success"))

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
        work (prepare "groupby" #(row-worker df exception (range (count (.getKeyIndex col-info))) false))
        fill (fn [groups]
               (run num-work (row-batches df batch-size) work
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

(defn- group-worker
  "The work on one group of a group-aggregate, given its key: the group's
   result rows, the formatted key followed by the aggregates and reordered
   by index."
  [df aggre-funcs index formatters groups]
  (let [groupby-index (mapv second (.getGroupbyKeys (:row-info df)))
        key-format (u/formatters-by-position (.getFormatter (:col-info df)) groupby-index)
        key-index (range (count groupby-index))]
    (fn [key]
      (let [pre (u/gets-format (groupby/key-values key) key-index key-format)
            cols (zipmap (range) (apply map vector (groupby/group-rows groups key)))
            res (reduce (fn [res [func i]]
                          (let [new (func (get cols i))
                                new (if (coll? new) new [new])
                                new (mapv (or (get formatters i) str) new)]
                            (if (or (= res []) (= (count new) (count (peek res))))
                              (conj res new)
                              (throw (Exception. "aggregation result is not of the same length")))))
                        []
                        aggre-funcs)]
        (if (= res [])
          [(u/gets pre index)]
          (mapv (fn [row] (u/gets (into pre row) index)) (apply map vector res)))))))

(defn start-aggre
  "Aggregate every group of groups on the pool and append the result rows
   to dist, in the order of the groups."
  [num-work df groups dist aggre-func index formatter out]
  (let [work (prepare "groupby aggregate" #(group-worker df aggre-func index formatter groups))]
    (run-stage "groupby aggregate"
               #(with-open [wtr (io/writer dist :append true)]
                  (run num-work (fn [] {:data (groupby/group-keys groups)}) work
                       (fn [rows]
                         (out wtr rows)))))
    "success"))

(defn start-join
  "Append to dist the rows that (joined row) returns for every row of a that
   passes the filters, in a's order."
  [num-work batch-size a dist exception joined out]
  (let [work (prepare "join" #(row-worker a exception (range (count (.getKeyIndex (:col-info a)))) false))]
    (run-stage "join"
               #(with-open [wtr (io/writer dist :append true)]
                  (run num-work (row-batches a batch-size) work
                       (fn [rows]
                         (doseq [row rows]
                           (when-let [rows (seq (joined row))]
                             (out wtr rows)))))))
    "success"))

(defn start-outer
  "Append to dist every group of a joined to b's group with the same key,
   then every group of b that had none. The rows of a have a-count columns,
   those of b b-count; a result row is both, reordered by write-index."
  [num-work a-groups b-groups dist a-count b-count write-index out]
  (let [a-nil [(vec (repeat a-count nil))]
        b-nil [(vec (repeat b-count nil))]
        joined (fn [a-rows b-rows]
                 (vec (for [a-row a-rows b-row b-rows]
                        (u/gets (into a-row b-row) write-index))))
        in-a? (set (groupby/group-keys a-groups))]
    (run-stage "outer join"
               #(with-open [wtr (io/writer dist :append true)]
                  (let [sink (fn [rows] (out wtr rows))]
                    (run num-work
                         (fn [] {:data (groupby/group-keys a-groups)})
                         (fn [key]
                           (joined (groupby/group-rows a-groups key)
                                   (or (groupby/group-rows b-groups key) b-nil)))
                         sink)
                    (run num-work
                         (fn [] {:data (remove in-a? (groupby/group-keys b-groups))})
                         (fn [key]
                           (joined a-nil (groupby/group-rows b-groups key)))
                         sink))))
    "success"))
