(ns shard.worker-observation
  "Retain supervisor observations of worker wrappers, not native custody proof."
  (:require [clojure.java.io :as io])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.time Instant]
           [java.util UUID]))

(defn- publish! [run {:keys [clone-index phase event] :as record}]
  (let [dir (.toPath (io/file run))
        dest (.resolve dir (str "worker-" clone-index "-phase-" phase
                                "-" (name event) ".edn"))
        tmp (Files/createTempFile dir ".worker-observation-" ".tmp"
                                  (make-array FileAttribute 0))]
    ;; Match the job receipt publication contract: complete, create-new
    ;; records. Never replace an earlier observation of the same phase.
    (try
      (spit (.toFile tmp) (pr-str record))
      (Files/createLink dest tmp)
      record
      (finally (Files/deleteIfExists tmp)))))

(defn record-launch!
  "Called after the supervisor has registered the actual child for cleanup.
   Keep the original Process in the returned worker; PID alone is not custody."
  [run manifest clone {:keys [index phase runtime workspace log process] :as worker}
   requested-at]
  (when-not (and (pos-int? index) (nat-int? phase)
                 (= (str workspace) (:mountpoint clone))
                 (instance? Process process))
    (throw (ex-info "Worker launch observation disagrees with its assignment"
                    {:index index :phase phase})))
  (let [record {:format :shard/worker-observation :version 1
                :scope :worker-wrapper :event :launch
                :run-directory (.getName (io/file run))
                :inventory-sha256 (:inventory-sha256 manifest)
                :clone-index index :phase phase :runtime runtime :clone clone
                :log (.getName (io/file log))
                :launch-id (str (UUID/randomUUID)) :pid (.pid ^Process process)
                :launch-requested-at (str requested-at)
                :launch-observed-at (str (Instant/now))}]
    (assoc worker :observed-process process
                  :launch-observation (publish! run record))))

(defn launch-registered!
  "The coordinator calls this under its shutdown lock. Register the child
   before publishing; a publication failure must not escape teardown."
  [run manifest clone started launch!]
  (let [requested-at (Instant/now)
        worker (launch!)]
    (swap! started conj worker)
    (record-launch! run manifest clone worker requested-at)))

(defn record-exit!
  "Observe termination through the same registered Process, before handoff.
   An exit is not evidence that all descendants or mounts are safe."
  [run {:keys [process observed-process launch-observation]}]
  (when-not (and launch-observation (instance? Process process)
                 (identical? process observed-process)
                 (= (:pid launch-observation) (.pid ^Process process))
                 (not (.isAlive ^Process process)))
    (throw (ex-info "Worker exit has not been observed for this launch" {})))
  (publish! run (assoc launch-observation :event :exit
                       :exit-code (.exitValue ^Process process)
                       :exit-observed-at (str (Instant/now)))))
