(ns shard.timeout-policy
  "CLI syntax and validation shared by the coordinator's timeout policy.
  No execution deadlines are changed by parsing alone."
  (:require [clojure.string :as str]))

(def max-duration-ms 86400000)
(def option-keys {"--timeout" :hard-timeout-ms
                  "--soft-timeout" :soft-timeout-ms
                  "--timeout-factor" :timeout-factor})
(def ^:private units {"h" 3600000 "m" 60000 "s" 1000 "ms" 1})
(def ^:private unit-order {"h" 4 "m" 3 "s" 2 "ms" 1})

(defn parse-duration-ms [value]
  ;; Whole-number components, descending unique units. Bound each component
  ;; before arithmetic; no floating-point conversion or unchecked overflow.
  (let [parts (when (string? value)
                (re-seq #"([0-9]+)(ms|h|m|s)" value))]
    (when-not (and (seq parts) (= value (apply str (map first parts)))
                   (apply > (map #(unit-order (nth % 2)) parts)))
      (throw (ex-info "Duration must use descending h, m, s, ms units (e.g. 15m or 1h30m)"
                      {:value value})))
    (let [total (reduce (fn [acc [_ digits unit]]
                          (let [n (try (Long/parseLong digits)
                                       (catch Exception _ nil))
                                scale (units unit)]
                            (when-not (and n (<= 0 n (quot max-duration-ms scale)))
                              (throw (ex-info "Duration exceeds 24h" {:value value})))
                            (+ acc (* n scale))))
                        0 parts)]
      (when-not (<= 1 total max-duration-ms)
        (throw (ex-info "Duration must be positive and no greater than 24h"
                        {:value value})))
      total)))

(defn parse-factor [value]
  ;; Exact decimal input, no NaN, Infinity, exponents, or float rounding.
  ;; Bound lexical size as well as requiring a multiplier greater than one.
  (when-not (and (string? value) (<= (count value) 64)
                 (re-matches #"[0-9]+(?:\.[0-9]+)?" value))
    (throw (ex-info "Timeout factor must be a finite decimal greater than 1"
                    {:value value})))
  (let [factor (bigdec value)]
    (when-not (> factor 1M)
      (throw (ex-info "Timeout factor must be greater than 1" {:value value})))
    factor))

(defn add-option [opts flag value]
  (let [k (get option-keys flag)]
    (when-not k (throw (ex-info "Unknown timeout option" {:flag flag})))
    (when (or (nil? value) (str/starts-with? value "--") (contains? opts k))
      (throw (ex-info (str "Missing or duplicate " flag) {:flag flag})))
    (assoc opts k (if (= k :timeout-factor)
                    (parse-factor value)
                    (parse-duration-ms value)))))

(defn finish-options [opts]
  (when (and (contains? opts :timeout-factor)
             (not (contains? opts :soft-timeout-ms)))
    (throw (ex-info "--timeout-factor requires --soft-timeout" {})))
  (cond-> opts
    (and (contains? opts :soft-timeout-ms)
         (not (contains? opts :timeout-factor)))
    (assoc :timeout-factor 2M)))
