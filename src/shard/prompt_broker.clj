(ns shard.prompt-broker
  "Coordinator-owned advisory notifications and staged asynchronous input.
  Neither interface grants permission to terminate a dispatch.")

(defn create [policies]
  {:scan (atom {:remaining (->> policies
                                (keep (fn [[id policy]]
                                        (when (= :eligible (:soft-state policy)) id)))
                                sort vec)
                :last-ns nil})
   :input (atom :idle)})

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

(defn notice-lines [{:keys [id worker-id runtime baseline-ms elapsed-ms
                           remaining-at-crossing-ms]}]
  [(str "SHARD SOFT TIMEOUT OBSERVED " id
        " worker " worker-id " runtime " (name runtime))
   (str "  Last normal execution: " baseline-ms " ms; elapsed: " elapsed-ms " ms")
   (str "  Hard budget remaining at observation: " remaining-at-crossing-ms " ms")
   "  Advisory only; execution continues."])

(defn request-input!
  "Stage one identity-bound line read, without blocking the coordinator.
  read-line! is an injected blocking terminal reader. It must not mutate
  coordinator/worker state. No real terminal reader is installed yet."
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

(defn close!
  "Discard pending input. A blocked daemon reader may outlive close, but
  cannot publish a reply or keep the process alive. Do not close stdin."
  [broker]
  (reset! (:input broker) :closed)
  nil)
