;; A test-only executable fixture. Never opens the production feature gate.
(require '[shard.prompt-broker :as broker])

(let [reader (broker/console-reader)
      mode (first *command-line-args*)
      b (broker/create {})
      notice {:id "a" :runtime :jvm :worker-id "w"
              :inventory-sha256 "fixture" :started-at "first-dispatch"
              :timeout-ms 30000 :baseline-ms 2000 :elapsed-ms 5000
              :remaining-at-crossing-ms 25000}
      now (System/nanoTime)
      emit! (fn [event]
              (doseq [line (broker/event-lines event)] (println line))
              (println "PROBE EVENT" (name (:kind event)))
              (flush))
      tick (fn [notices current?]
             (broker/advance! b (System/nanoTime) notices current?
                              reader true emit!))]
  (println "PROBE CONSOLE" (boolean reader))
  (flush)
  (try
    (tick [notice] (constantly true))
    (cond
      (nil? reader) (println "PROBE UNATTENDED")
      (= "no-answer" mode)
      (do (Thread/sleep 200)
          (tick [] (constantly true))
          (println "PROBE CONTINUED WITHOUT ANSWER"))
      (= "stale" mode)
      (do
        (tick [] (constantly false))
        (loop []
          (when (> (- (System/nanoTime) now) 15000000000)
            (throw (ex-info "Timed out waiting for stale terminal answer" {})))
          (let [intent (tick [] (constantly false))]
            (when intent (throw (ex-info "Stale reply authorized intervention" {}))))
          (if (= :idle @(:input b))
            (println "PROBE STALE DISCARDED")
            (do (Thread/sleep 20) (recur)))))
      :else
      (loop []
        (when (> (- (System/nanoTime) now) 15000000000)
          (throw (ex-info "Timed out waiting for terminal answer" {})))
        (let [intent (tick [] (constantly true))]
          (cond
            intent (println "PROBE INTENT" (:selection intent) (get-in intent [:dispatch :id]))
            (= :closed @(:input b)) (println "PROBE INPUT CLOSED")
            (empty? (broker/pending b)) (println "PROBE DECLINED")
            :else (do (Thread/sleep 20) (recur))))))
    (finally (broker/close! b) (flush))))
