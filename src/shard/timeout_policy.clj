(ns shard.timeout-policy
  "CLI validation and pure per-job timeout policy calculation.
  Parsing and policy resolution alone do not interrupt execution."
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

(defn- valid-deadline? [ms]
  (and (integer? ms) (<= 1 ms max-duration-ms)))

(defn resolve-job-policy
  "Resolve one job's policy using its effective hard deadline and a validated
  normal-completion baseline (or nil). Preserve the provenance unchanged.
  No scheduling fallback, wall clock, terminal or execution state is read."
  [hard-ms opts baseline]
  (when-not (valid-deadline? hard-ms)
    (throw (ex-info "Invalid effective hard deadline" {:hard-ms hard-ms})))
  (let [opts (finish-options opts)
        policy {:hard-timeout-ms hard-ms
                :soft-state :disabled
                :soft-deadline-ms nil}]
    (if-not (contains? opts :soft-timeout-ms)
      policy
      (let [minimum (:soft-timeout-ms opts)
            factor (:timeout-factor opts)
            enabled (assoc policy :soft-minimum-ms minimum
                                  :timeout-factor factor
                                  :baseline baseline)]
        (when-not (valid-deadline? minimum)
          (throw (ex-info "Invalid soft minimum" {:minimum minimum})))
        (when-not (and (or (decimal? factor) (integer? factor)) (> factor 1))
          (throw (ex-info "Invalid exact timeout factor" {:factor factor})))
        (if (nil? baseline)
          (assoc enabled :soft-state :no-history)
          (let [duration (:duration-ms baseline)]
            (when-not (and (map? baseline)
                           (integer? duration) (<= 0 duration)
                           (#{:passed :failed} (:status baseline)))
              (throw (ex-info "Invalid normal execution baseline" {:baseline baseline})))
            ;; Exact decimal arithmetic. Compare the unrounded product
            ;; with the bounded hard deadline BEFORE converting to long.
            ;; Even enormous historical durations/factors cannot wrap
            ;; around and produce an early prompt.
            (let [raw (max (bigdec minimum)
                           (* (bigdec factor) (bigdec duration)))]
              (if (>= raw hard-ms)
                (assoc enabled :soft-state :hard-precedes)
                (let [floor-ms (long raw)
                      ceil-ms (if (= raw (bigdec floor-ms))
                                floor-ms (inc floor-ms))]
                  ;; Rounding UP can itself reach the hard deadline.
                  (if (< ceil-ms hard-ms)
                    (assoc enabled :soft-state :eligible
                                   :soft-deadline-ms ceil-ms)
                    (assoc enabled :soft-state :hard-precedes)))))))))))

(defn resolve-policies
  "Freeze the pure policy for each selected job before execution."
  [jobs opts baselines]
  (into (sorted-map)
        (map (fn [{:keys [id timeout-ms]}]
               [id (resolve-job-policy timeout-ms opts (get baselines id))]))
        jobs))

(defn policy-options [opts]
  (select-keys (finish-options opts) [:soft-timeout-ms :timeout-factor]))

(defn policy-envelope [opts policies]
  {:format :shard/timeout-policy :version 1
   :options (policy-options opts) :jobs policies})

(defn coverage [policies]
  (merge (zipmap [:disabled :no-history :hard-precedes :eligible] (repeat 0))
         (frequencies (map :soft-state (vals policies)))))

(defn crossing-observer
  "Return a dispatch-local one-shot observer, or nil for an ineligible policy.
  The caller supplies elapsed monotonic milliseconds only while awaiting
  execution, never during admission, teardown or after a terminal reply.
  A delayed observation at/after the hard deadline is deliberately ignored."
  [policy notify!]
  (when (= :eligible (:soft-state policy))
    (let [emitted? (atom false)
          soft (:soft-deadline-ms policy)
          hard (:hard-timeout-ms policy)]
      (fn [elapsed-ms]
        (when (and (integer? elapsed-ms) (<= soft elapsed-ms) (< elapsed-ms hard)
                   (compare-and-set! emitted? false true))
          (notify! elapsed-ms))))))
