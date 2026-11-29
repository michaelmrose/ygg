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
