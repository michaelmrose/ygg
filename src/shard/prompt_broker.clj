(ns shard.prompt-broker
  "Coordinator-owned advisory notifications and staged asynchronous input.
  Neither interface grants permission to terminate a dispatch."
  (:require [clojure.string :as str]))

(defn create [policies]
  {:scan (atom {:remaining (->> policies
                                (keep (fn [[id policy]]
                                        (when (= :eligible (:soft-state policy)) id)))
                                sort vec)
                :last-ns nil})
   :input (atom :idle)
   :lifecycle (atom {:next-id 1 :pending (sorted-map) :warned? false :closed? false})})

(defn poll!
  "Inspect eligible jobs at most twice per second, using a monotonic clock.
  read-notice returns nil (not observed), :terminal (no notice needed), or
  a validated advisory map. Only the coordinator calls poll!. Each observed
  or terminal job is removed from the scan; no job can be prompted twice."
  [broker now-ns read-notice]
  (let [{:keys [remaining last-ns]} @(:scan broker)]
    (when (and (seq remaining)
               (or (nil? last-ns) (>= (- now-ns last-ns) 500000000)))
      (let [[waiting notices]
            (reduce (fn [[waiting notices] id]
                      (let [notice (read-notice id)]
                        (cond
                          (nil? notice) [(conj waiting id) notices]
                          (= :terminal notice) [waiting notices]
                          :else [waiting (conj notices notice)])))
                    [[] []] remaining)]
        (reset! (:scan broker) {:remaining waiting :last-ns now-ns})
        notices))))

(defn console-reader
  "Return a blocking line reader only for a JVM-recognized console.
  Capture the coordinator's stdin binding; never read piped input or open
  /dev/tty behind the caller's back. Use the ordinary input stream, not
  Console.readLine, so a blocked reader does not own the console's output
  monitor. Call only from the asynchronous broker input thread."
  []
  (when (System/console)
    (let [input *in*]
      (fn [] (binding [*in* input] (read-line))))))

(defn duration-text [ms]
  (let [h (quot ms 3600000)
        m (quot (rem ms 3600000) 60000)
        s (quot (rem ms 60000) 1000)
        fraction (rem ms 1000)]
    (str/join " "
              (cond-> []
                (pos? h) (conj (str h "h"))
                (pos? m) (conj (str m "m"))
                (pos? s) (conj (str s "s"))
                (or (pos? fraction) (zero? ms)) (conj (str fraction "ms"))))))

(defn- timing-lines [{:keys [baseline-ms elapsed-ms remaining-at-crossing-ms]}]
  [(str "  Last normal execution: " (duration-text baseline-ms)
        "; elapsed at observation: " (duration-text elapsed-ms))
   (str "  Hard budget remaining at observation: "
        (duration-text remaining-at-crossing-ms))])

(defn notice-lines [{:keys [id worker-id runtime] :as notice}]
  (into [(str "SHARD SOFT TIMEOUT OBSERVED " id
              " worker " worker-id " runtime " (name runtime))]
        (concat (timing-lines notice)
                ["  Advisory only; execution continues."])))

(defn request-input!
  "Stage one identity-bound line read, without blocking the coordinator.
  read-line! is an injected blocking terminal reader. It must not mutate
  coordinator/worker state. The production reader requires a console."
  [broker ticket read-line!]
  (let [input (:input broker)
        waiting {:status :reading :ticket ticket}]
    (when (compare-and-set! input :idle waiting)
      (try
        (let [thread (Thread.
                       (fn []
                         (let [reply (try
                                       (if-some [line (read-line!)]
                                         {:status :line :line line}
                                         {:status :eof})
                                       (catch Throwable _
                                         {:status :input-error}))]
                           ;; Closing the broker invalidates even a late line.
                           (compare-and-set! input waiting (assoc reply :ticket ticket))))
                       "shard-terminal-input")]
          (.setDaemon thread true)
          (.start thread)
          true)
        (catch Throwable _
          (compare-and-set! input waiting {:status :input-error :ticket ticket})
          true)))))

(defn take-input!
  "Return an available reply without waiting. EOF/error disables further
  reads for this broker. Tickets are data, never cancellation authority."
  [broker]
  (let [input (:input broker)
        reply @input]
    (when (and (map? reply) (#{:line :eof :input-error} (:status reply)))
      (when (compare-and-set! input reply (if (= :line (:status reply)) :idle :closed))
        reply))))

(declare clear-pending!)

(defn close!
  "Discard pending input. A blocked daemon reader may outlive close, but
  cannot publish a reply or keep the process alive. Do not close stdin."
  [broker]
  (locking broker
    (reset! (:input broker) :closed)
    (swap! (:lifecycle broker) assoc :closed? true)
    (clear-pending! broker))
  nil)

(def ^:private dispatch-keys
  [:inventory-sha256 :id :runtime :worker-id :started-at :timeout-ms])

(defn dispatch-ticket [notice]
  (select-keys notice dispatch-keys))

(defn- clear-pending! [broker]
  (swap! (:lifecycle broker) assoc :pending (sorted-map))
  nil)

(defn pending [broker]
  (vals (:pending @(:lifecycle broker))))

(defn- enqueue! [broker now-ns notice]
  ;; Selection numbers belong to this broker only, and are never reused.
  ;; This monotonic cutoff is an upper bound (the crossing may have been
  ;; discovered late). Only the executing worker knows the exact deadline.
  (let [{:keys [next-id]} @(:lifecycle broker)
        entry {:selection next-id
               :dispatch (dispatch-ticket notice)
               :notice notice
               :seen-ns now-ns
               :budget-ms (:remaining-at-crossing-ms notice)}]
    (swap! (:lifecycle broker)
           (fn [state]
             (-> state
                 (update :next-id inc)
                 (assoc-in [:pending next-id] entry))))
    entry))

(defn- expire! [broker now-ns current?]
  (let [expired (filterv (fn [{:keys [seen-ns budget-ms dispatch]}]
                           (or (>= (quot (- now-ns seen-ns) 1000000) budget-ms)
                               (not (current? dispatch))))
                         (pending broker))]
    (swap! (:lifecycle broker) update :pending
           #(apply dissoc % (map :selection expired)))
    (mapv (fn [entry] {:kind :expired :entry entry}) expired)))

(defn- unattended! [broker reason]
  ;; Warn once per loss of terminal availability; crossings themselves
  ;; continue to be emitted by poll!, even after input closes.
  (clear-pending! broker)
  (reset! (:input broker) :closed)
  (when-not (:warned? @(:lifecycle broker))
    (swap! (:lifecycle broker) assoc :warned? true)
    {:kind :unattended :reason reason}))

(defn- resolve-reply! [broker reply current?]
  (let [{:keys [status ticket line]} reply
        selection (:selection ticket)
        entry (get-in @(:lifecycle broker) [:pending selection])]
    (if (not= :line status)
      (unattended! broker status)
      (if (and entry
               (= ticket (select-keys entry [:selection :dispatch]))
               (current? (:dispatch entry)))
        (do
          ;; Any answer dismisses this dispatch once. Unrecognized input
          ;; is a safe decline rather than another prompt or implicit yes.
          (swap! (:lifecycle broker) update :pending dissoc selection)
          {:kind (if (= "y" (str/lower-case (str/trim line)))
                   :abort-intent :declined)
           :entry entry})
        (do
          (swap! (:lifecycle broker) update :pending dissoc selection)
          {:kind :stale :ticket ticket})))))

(defn- advance-open!
  "One coordinator tick with the broker monitor held. notices come from the one-shot validated scan.
  current? is an advisory dispatch-liveness predicate, not kill authority.
  emit! receives presentation events. A nil reader is unattended mode.
  When intervention-ready? is false, never read stdin or advertise abort.
  Production enables intervention for eligible dispatches; tests may disable it.
  Return at most one identity-bound intent; the caller must revalidate it."
  [broker now-ns notices current? read-line! intervention-ready? emit!]
  (let [interactive? (and read-line! intervention-ready?
                          (not= :closed @(:input broker)))]
    (doseq [notice notices]
      (emit! {:kind :notice :notice notice})
      (when (and interactive? (current? (dispatch-ticket notice)))
        (let [entry (enqueue! broker now-ns notice)]
          (emit! {:kind :queued :entry entry}))))
    (when (and (seq notices) (nil? read-line!))
      (when-let [warning (unattended! broker :no-terminal)] (emit! warning)))
    (doseq [event (expire! broker now-ns current?)] (emit! event))
    (let [decision (when-let [reply (take-input! broker)]
                     (resolve-reply! broker reply current?))]
      (when decision (emit! decision))
      ;; Never start another read while the previous read is outstanding.
      ;; Expiring a displayed prompt does not rebind its blocked reader.
      (when (and intervention-ready? read-line!
                 (= :idle @(:input broker)))
        (when-let [entry (first (pending broker))]
          (let [ticket (select-keys entry [:selection :dispatch])]
            ;; Display before arming input. The coordinator is the sole
            ;; presenter; the worker processes write to separate log files.
            (emit! {:kind :prompt :entry entry})
            (request-input! broker ticket read-line!))))
      (when (= :abort-intent (:kind decision))
        (select-keys (:entry decision) [:selection :dispatch])))))

(defn advance!
  "Serialize a coordinator tick against close!. The asynchronous reader
  still never holds the broker monitor while waiting on terminal input.
  An intent returned before close must be checked at publication."
  [broker now-ns notices current? read-line! intervention-ready? emit!]
  (locking broker
    (when-not (:closed? @(:lifecycle broker))
      (advance-open! broker now-ns notices current? read-line!
                     intervention-ready? emit!))))

(defn event-lines [{:keys [kind notice entry reason ticket]}]
  (let [number (or (:selection entry) (:selection ticket))]
    (case kind
      :notice (notice-lines notice)
      :queued [(str "SHARD SOFT TIMEOUT QUEUED #" number " "
                    (get-in entry [:dispatch :id]))]
      :prompt (into [(str "SHARD SOFT TIMEOUT #" number " "
                          (get-in entry [:dispatch :id])
                          " worker " (get-in entry [:dispatch :worker-id])
                          " runtime " (name (get-in entry [:dispatch :runtime])))]
                    (concat (timing-lines (:notice entry))
                            ["Abort this job? [y/N] All jobs continue while you decide."]))
      :expired [(str "SHARD SOFT TIMEOUT #" number " expired; any late answer is ignored.")
                "  If its question is still displayed, press Enter to dismiss it."]
      :declined [(str "SHARD SOFT TIMEOUT #" number " dismissed; execution continues.")]
      :stale [(str "SHARD SOFT TIMEOUT #" number " answer ignored: dispatch no longer current.")]
      :unattended [(str "SHARD SOFT TIMEOUT: operator input unavailable (" (name reason)
                        "); jobs continue until completion or hard timeout.")]
      ;; Intent is not a terminal outcome and must not be displayed as one.
      :abort-intent [(str "SHARD SOFT TIMEOUT #" number " abort intent recorded; awaiting worker decision.")]
      [])))
