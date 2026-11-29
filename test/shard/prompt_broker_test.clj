(ns shard.prompt-broker-test
  (:require [clojure.test :refer [deftest is testing]]
            [shard.prompt-broker :as broker]))

(deftest advisory-scan-is-bounded-and-one-shot
  (let [b (broker/create {"z" {:soft-state :eligible}
                          "a" {:soft-state :eligible}
                          "b" {:soft-state :no-history}
                          "c" {:soft-state :eligible}})
        reads (atom [])
        events (atom {"a" {:id "a"} "z" :terminal})
        read! (fn [id] (swap! reads conj id) (get @events id))]
    (is (= [{:id "a"}] (broker/poll! b 0 read!)))
    (is (= ["a" "c" "z"] @reads))
    (is (nil? (broker/poll! b 499999999 read!)))
    (swap! events assoc "c" {:id "c"})
    (is (= [{:id "c"}] (broker/poll! b 500000000 read!)))
    (is (nil? (broker/poll! b 1000000000 read!)))
    (is (= ["a" "c" "z" "c"] @reads))))

(defn- await-reply [b]
  (let [deadline (+ (System/nanoTime) 3000000000)]
    (loop []
      (or (broker/take-input! b)
          (when (< (System/nanoTime) deadline)
            (Thread/sleep 5)
            (recur))))))

(deftest blocking-input-does-not-block-advisory-polling
  (let [b (broker/create {"a" {:soft-state :eligible}})
        entered (promise)
        answer (promise)
        ticket {:id "a" :started-at "first-dispatch"}]
    (try
      (is (true? (broker/request-input! b ticket #(do (deliver entered true) @answer))))
      (is (= true (deref entered 3000 :timeout)))
      (is (nil? (broker/take-input! b)))
      (is (nil? (broker/request-input! b {:id "other"} #(throw (Exception. "second reader")))))
      (is (= [{:id "a"}] (broker/poll! b 0 (fn [id] {:id id}))))
      (deliver answer "n")
      (is (= {:status :line :ticket ticket :line "n"} (await-reply b)))
      (is (true? (broker/request-input! b ticket (constantly nil))))
      (is (= {:status :eof :ticket ticket} (await-reply b)))
      (is (nil? (broker/request-input! b ticket (constantly "y"))))
      (finally
        (deliver answer "n")
        (broker/close! b)))))

(deftest close-discards-late-replies
  (let [b (broker/create {})
        answer (promise)]
    (try
      (is (true? (broker/request-input! b :old (fn [] @answer))))
      (broker/close! b)
      (deliver answer "y")
      (is (nil? (broker/take-input! b)))
      (is (nil? (broker/request-input! b :new (constantly "y"))))
      (finally (deliver answer "y")))))

(deftest observation-output-does-not-offer-an-abort
  (is (= ["SHARD SOFT TIMEOUT OBSERVED a worker w runtime jvm"
          "  Last normal execution: 2s; elapsed at observation: 5s"
          "  Hard budget remaining at observation: 10s"
          "  Advisory only; execution continues."]
         (broker/notice-lines {:id "a" :worker-id "w" :runtime :jvm
                               :baseline-ms 2000 :elapsed-ms 5000
                               :remaining-at-crossing-ms 10000}))))

(defn- example-notice [id worker]
  {:id id :worker-id worker :runtime :jvm :inventory-sha256 "inventory"
   :started-at "first-dispatch" :timeout-ms 10000
   :elapsed-ms 5000 :baseline-ms 2000 :remaining-at-crossing-ms 5000})

(deftest unattended-and-gated-never-read
  (doseq [[reader ready? expected] [[nil true [:notice :unattended :notice]]
                                    [(fn [] (throw (Exception. "must not read")))
                                     false [:notice :notice]]]]
    (let [b (broker/create {})
          events (atom [])
          tick #(broker/advance! b 0 % (constantly true) reader ready?
                                 (fn [event] (swap! events conj event)))]
      (tick [(example-notice "a" "w")])
      (tick [(example-notice "b" "w")])
      (is (= expected (mapv :kind @events)))
      (is (empty? (broker/pending b)))
      (is (nil? (broker/take-input! b)))
      (broker/close! b))))

(defn- wait-input-ready! [b]
  ;; Wait for the daemon to publish a reply without consuming it.
  (let [deadline (+ (System/nanoTime) 3000000000)]
    (loop []
      (let [state @(:input b)]
        (cond
          (and (map? state) (#{:line :eof :input-error} (:status state))) true
          (< (System/nanoTime) deadline) (do (Thread/sleep 5) (recur))
          :else false)))))

(deftest queued-prompt-expiry-never-rebinds-a-late-answer
  (let [b (broker/create {})
        a (example-notice "a" "w1")
        c (example-notice "c" "w2")
        active (atom #{(broker/dispatch-ticket a) (broker/dispatch-ticket c)})
        answers [(promise) (promise)]
        reads (atom -1)
        reader #(deref (nth answers (swap! reads inc)))
        events (atom [])
        tick #(broker/advance! b %1 %2 (fn [d] (contains? @active d))
                                 reader true (fn [e] (swap! events conj e)))]
    (try
      (is (nil? (tick 0 [a c])))
      (is (= [1 2] (mapv :selection (broker/pending b))))
      (is (= [:notice :queued :notice :queued :prompt] (mapv :kind @events)))
      ;; The first worker completes or is replaced while its read blocks.
      (swap! active disj (broker/dispatch-ticket a))
      (is (nil? (tick 1000000 [])))
      (is (= [2] (mapv :selection (broker/pending b))))
      (deliver (first answers) "y")
      (is (wait-input-ready! b))
      (is (nil? (tick 2000000 [])))
      (is (= [:expired :stale :prompt] (mapv :kind (take-last 3 @events))))
      (deliver (second answers) "n")
      (is (wait-input-ready! b))
      (is (nil? (tick 3000000 [])))
      (is (empty? (broker/pending b)))
      (is (= :declined (:kind (last @events))))
      (tick 4000000 [])
      (is (= 2 (count (filter #(= :prompt (:kind %)) @events))))
      (finally
        (doseq [p answers] (deliver p "n"))
        (broker/close! b)))))

(deftest cutoff-and-eof-do-not-create-abort-intents
  (doseq [[answer elapsed expected] [["y" 5000000000 :stale]
                                     [nil 1000000 :unattended]
                                     ["" 1000000 :declined]
                                     ["garbage" 1000000 :declined]
                                     ["Y" 1000000 :abort-intent]]]
    (let [b (broker/create {})
          a (example-notice "a" "w")
          events (atom [])
          tick #(broker/advance! b %1 %2 (constantly true)
                                  (constantly answer) true
                                  (fn [e] (swap! events conj e)))]
      (try
        (is (nil? (tick 0 [a])))
        (is (wait-input-ready! b))
        (is (= (when (= expected :abort-intent)
                 {:selection 1 :dispatch (broker/dispatch-ticket a)})
               (tick elapsed [])))
        (is (= expected (:kind (last @events))))
        (is (empty? (broker/pending b)))
        (finally (broker/close! b))))))

(deftest closed-broker-cannot-present-or-requeue-notices
  (let [b (broker/create {})
        events (atom [])
        reads (atom 0)
        notice (example-notice "a" "w")]
    (broker/close! b)
    (is (nil? (broker/advance! b 0 [notice] (constantly true)
                               (fn [] (swap! reads inc) "y")
                               true #(swap! events conj %))))
    (is (empty? @events))
    (is (zero? @reads))
    (is (empty? (broker/pending b)))
    (is (nil? (broker/request-input! b :late (constantly "y"))))))

(deftest exact-duration-formatting-and-prompt-context
  (doseq [[ms expected] [[0 "0ms"] [1 "1ms"] [999 "999ms"]
                         [1000 "1s"] [1234 "1s 234ms"] [60000 "1m"]
                         [300000 "5m"] [3661001 "1h 1m 1s 1ms"]]]
    (is (= expected (broker/duration-text ms))))
  (let [notice (example-notice "a" "w")
        entry {:selection 3 :dispatch (broker/dispatch-ticket notice)
               :notice notice}]
    (is (= ["SHARD SOFT TIMEOUT #3 a worker w runtime jvm"
            "  Last normal execution: 2s; elapsed at observation: 5s"
            "  Hard budget remaining at observation: 5s"
            "Abort this job? [y/N] All jobs continue while you decide."]
           (broker/event-lines {:kind :prompt :entry entry})))
    (is (= ["SHARD SOFT TIMEOUT #3 expired; any late answer is ignored."
            "  If its question is still displayed, press Enter to dismiss it."]
           (broker/event-lines {:kind :expired :entry entry})))))
