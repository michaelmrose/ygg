(ns shard.assurance-selection
  "Dedicated Gesso managed assurance selection; not a generic command escape."
  (:require [clojure.string :as str]))

(defn- require! [ok message]
  (when-not ok (throw (ex-info message {}))))

(defn- run-path? [path]
  (and (string? path) (not (str/blank? path))
       (not (str/starts-with? path "--"))))

(defn parse-selection! [workers scope path namespace timeout-opts args]
  (require! (and workers (not-any? some? [scope path namespace])
                 (empty? timeout-opts) (= 1 (count args))
                 (run-path? (first args)))
            "--assurance-run requires one run file after --workers; no other selection or timeout options")
  {:workers workers :assurance-run (first args)})

(defn validate-selection! [gesso? opts]
  (when (contains? opts :assurance-run)
    (require! (and gesso? (run-path? (:assurance-run opts))
                   (not-any? some? (map opts [:scope :path :namespace :inventory-command]))
                   (not-any? #(contains? opts %) [:hard-timeout-ms :soft-timeout-ms :timeout-factor]))
              "Managed assurance requires a Gesso project and default timeouts")))

(defn inventory-command [opts]
  ["bb" "assurance:managed-inventory" (:assurance-run opts)])

(def ^:private prepared-prefix
  ["clojure" "-M" "-m" "gesso.assurance.example.claim-profile-run" "prepared-job"])

(defn verify-inventory! [head inventory read-edn!]
  (let [{:keys [jobs runtimes]} inventory]
    (require! (and (vector? jobs) (seq jobs) (map? runtimes))
              "Managed assurance inventory is empty or malformed")
    (let [inputs
          (mapv (fn [{:keys [id command gate runtime unit]}]
                  (require! (and (vector? command) (= 6 (count command))
                                 (= prepared-prefix (pop command)) (string? (peek command))
                                 (not= :integrity gate)
                                 (= :subprocess (get-in runtimes [runtime :execution]))
                                 (= :gesso-assurance-job (:type unit)))
                            "Unadmitted managed assurance job")
                  (let [{:keys [request binding job-id] :as input}
                        (read-edn! (peek command) "managed assurance job")]
                    (require! (and (= #{:request :binding :job-id} (set (keys input)))
                                   (map? request) (map? binding)
                                   (keyword? job-id) (namespace job-id)
                                   (= job-id (:profile-job-id unit))
                                   (= id (str (namespace job-id) "-" (name job-id)))
                                   (= head (:revision binding))
                                   (string? (:run-fingerprint binding))
                                   (not (str/blank? (:run-fingerprint binding)))
                                   (= (:run-fingerprint unit) (:run-fingerprint binding))
                                   (= (:plan-fingerprint unit) (:plan-fingerprint binding)))
                              "Foreign managed assurance job identity")
                    (select-keys input [:request :binding])))
                jobs)]
      (require! (apply = inputs) "Managed assurance jobs belong to different frozen runs"))))
