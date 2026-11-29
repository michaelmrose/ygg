(ns shard.timeout-policy-test
  (:require [clojure.test :refer [deftest is]]
            [shard.timeout-policy :as policy]))

(deftest duration-syntax-and-bounds
  (doseq [[input ms] [["1ms" 1] ["30s" 30000] ["5m" 300000]
                      ["1h" 3600000] ["1h30m" 5400000]
                      ["1m2s3ms" 62003] ["24h" 86400000]]]
    (is (= ms (policy/parse-duration-ms input)) input))
  (doseq [input [nil "" "5" "0s" "-1m" "1.5m" "1 m" "1M"
                 "1m2m" "1s1m" "1m!" "24h1ms" "25h"
                 "999999999999999999999999h"]]
    (is (thrown? Exception (policy/parse-duration-ms input)) (pr-str input))))

(deftest factor-and-option-validation
  (is (= 2M (policy/parse-factor "2")))
  (is (= 2.125M (policy/parse-factor "2.125")))
  (doseq [input [nil "" "1" "0.99" "-2" "NaN" "Infinity" "2e2" "2."]]
    (is (thrown? Exception (policy/parse-factor input)) (pr-str input)))
  (is (= {} (policy/finish-options {})))
  (is (= {:soft-timeout-ms 300000 :timeout-factor 2M}
         (policy/finish-options (policy/add-option {} "--soft-timeout" "5m"))))
  (is (thrown? Exception (policy/finish-options {:timeout-factor 2M})))
  (is (thrown? Exception (policy/add-option {:hard-timeout-ms 1} "--timeout" "5m"))))

(defn- normal-baseline [ms]
  {:duration-ms ms :status :passed :run-id "run-example"})

(deftest adaptive-threshold-agreed-examples
  (let [opts {:soft-timeout-ms 300000 :timeout-factor 2M}
        hard 900000]
    (doseq [[duration expected state]
            [[10000 300000 :eligible]
             [120000 300000 :eligible]
             [150000 300000 :eligible]
             [180000 360000 :eligible]
             [300000 600000 :eligible]
             [420000 840000 :eligible]
             [450000 nil :hard-precedes]
             [600000 nil :hard-precedes]
             [nil nil :no-history]
             [0 300000 :eligible]]]
      (let [baseline (when (some? duration) (normal-baseline duration))
            result (policy/resolve-job-policy hard opts baseline)]
        (is (= hard (:hard-timeout-ms result)))
        (is (= expected (:soft-deadline-ms result)) (pr-str duration))
        (is (= state (:soft-state result)) (pr-str duration))
        (is (= baseline (:baseline result)))))))

(deftest exact-rounding-and-hard-precedence
  (let [opts {:soft-timeout-ms 1 :timeout-factor 1.25M}
        resolve #(policy/resolve-job-policy %1 opts (normal-baseline %2))]
    (is (= 5 (:soft-deadline-ms (resolve 10 4))))
    (is (= 4 (:soft-deadline-ms (resolve 10 3))))
    (is (= :hard-precedes (:soft-state (resolve 4 3))))
    (is (= :hard-precedes (:soft-state (resolve 5 4))))
    (is (= :eligible (:soft-state (resolve 6 4))))
    (is (= :hard-precedes
           (:soft-state (resolve 86400000 999999999999999999999999999999N))))
    (is (= :hard-precedes
           (:soft-state (policy/resolve-job-policy
                          86400000 {:soft-timeout-ms 1
                                    :timeout-factor 999999999999999999999999999999M}
                          (normal-baseline 1)))))
    (is (= :hard-precedes
           (:soft-state (policy/resolve-job-policy
                          5 {:soft-timeout-ms 6}
                          (normal-baseline 0)))))
    (is (= :no-history
           (:soft-state (policy/resolve-job-policy 5 {:soft-timeout-ms 6} nil))))
    ;; A fraction smaller than ordinary double precision must still
    ;; round up; using float arithmetic would incorrectly allow 2 ms.
    (is (= 3 (:soft-deadline-ms
               (policy/resolve-job-policy
                 10 {:soft-timeout-ms 1
                     :timeout-factor 2.000000000000000000000000000001M}
                 (normal-baseline 1)))))))

(deftest resolved-policy-rejects-invalid-input
  (doseq [hard [nil 0 -1 86400001 1.5 "15m"]]
    (is (thrown? Exception (policy/resolve-job-policy hard {} nil))))
  (doseq [minimum [nil 0 -1 86400001 1.5 "5m"]]
    (is (thrown? Exception (policy/resolve-job-policy
                            900000 {:soft-timeout-ms minimum} nil))))
  (doseq [factor [nil 1 0 -2 2.5 "2" ##NaN ##Inf]]
    (is (thrown? Exception (policy/resolve-job-policy
                            900000 {:soft-timeout-ms 300000 :timeout-factor factor}
                            nil))))
  (is (thrown? Exception (policy/resolve-job-policy 900000 {:timeout-factor 2M} nil)))
  (doseq [baseline [{} {:status :passed :duration-ms nil}
                    {:status :failed :duration-ms -1}
                    {:status :passed :duration-ms 1.5}
                    {:status :timed-out :duration-ms 2000}
                    {:status :aborted :duration-ms 2000}
                    {:status :blocked :duration-ms 0}
                    {:status :execution-error :duration-ms 1}]]
    (is (thrown? Exception (policy/resolve-job-policy
                            900000 {:soft-timeout-ms 300000} baseline)))))

(deftest policies-are-per-job-and-independent-of-scheduling-estimates
  (let [jobs [{:id "a" :timeout-ms 900000}
              {:id "b" :timeout-ms 1800000}
              {:id "c" :timeout-ms 900000}]
        baselines {"a" (normal-baseline 600000)
                   "b" (assoc (normal-baseline 600000) :status :failed)
                   "unselected" (normal-baseline 1)}
        resolved (policy/resolve-policies jobs {:soft-timeout-ms 300000} baselines)]
    (is (= #{"a" "b" "c"} (set (keys resolved))))
    (is (= :hard-precedes (get-in resolved ["a" :soft-state])))
    (is (= 1200000 (get-in resolved ["b" :soft-deadline-ms])))
    (is (= :no-history (get-in resolved ["c" :soft-state])))
    (is (= {:hard-timeout-ms 900000 :soft-state :disabled :soft-deadline-ms nil}
           (get (policy/resolve-policies jobs {} baselines) "a")))))

(deftest crossing-observer-is-once-only-and-hard-deadline-bounded
  (let [events (atom [])
        eligible {:soft-state :eligible :soft-deadline-ms 5000 :hard-timeout-ms 15000}
        observe (policy/crossing-observer eligible #(swap! events conj %))]
    (doseq [ms [0 4999 5000 5001 14999 15000 16000]] (observe ms))
    (is (= [5000] @events))
    (doseq [state [:disabled :no-history :hard-precedes]]
      (is (nil? (policy/crossing-observer (assoc eligible :soft-state state) identity))))
    (let [late (policy/crossing-observer eligible #(swap! events conj %))]
      (late 15000)
      (late 15001)
      (is (= [5000] @events)))
    (let [other (policy/crossing-observer eligible #(swap! events conj %))]
      (other 4999)
      (is (= [5000] @events))
      (other 5100)
      (is (= [5000 5100] @events)))))
