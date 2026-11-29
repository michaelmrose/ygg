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
          "  Last normal execution: 2000 ms; elapsed: 5000 ms"
          "  Hard budget remaining at observation: 10000 ms"
          "  Advisory only; execution continues."]
         (broker/notice-lines {:id "a" :worker-id "w" :runtime :jvm
                               :baseline-ms 2000 :elapsed-ms 5000
                               :remaining-at-crossing-ms 10000}))))
