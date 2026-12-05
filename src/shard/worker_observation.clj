(ns shard.worker-observation
  "Retain supervisor observations of worker wrappers, not native custody proof."
  (:require [clojure.java.io :as io]
            [shard.native-worker-observation :as native]
            [shard.zfs-worker-observation :as zfs])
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

(defn- native-record [launch event sample]
  (merge (select-keys launch [:clone-index :phase :runtime :clone :run-directory
                             :inventory-sha256 :launch-id :pid :launch-requested-at
                             :launch-observed-at :exit-code :exit-observed-at])
         {:format :shard/native-wrapper-observation :version 1
          :event event :scope :wrapper-boundary-samples :sample sample}))

(defn- zfs-record [wrapper event samples]
  (assoc (native-record wrapper event samples)
         :format :shard/zfs-wrapper-observation :scope :dataset-boundary-samples))

(defn launch-registered!
  "The coordinator calls this under its shutdown lock. Register the child
   before publishing; a publication failure must not escape teardown."
  [run manifest clone started launch!]
  (let [before (native/workspace-sample (:mountpoint clone))
        before-zfs (zfs/sample clone before)
        requested-at (Instant/now)
        worker (launch!)]
    (swap! started conj worker)
    (let [bound (record-launch! run manifest clone worker requested-at)
          sample (native/launch-sample before (:workspace worker) (:process worker))]
      (publish! run (native-record (:launch-observation bound) :native-launch-observation sample))
      (publish! run (zfs-record (:launch-observation bound) :zfs-launch-observation
                                {:before before-zfs :after (zfs/sample clone (:after sample))}))
      (assoc bound :native-launch-sample sample))))

(defn record-exit!
  "Observe termination through the same registered Process, before handoff.
   An exit is not evidence that all descendants or mounts are safe."
  [run {:keys [process observed-process launch-observation native-launch-sample workspace]}]
  (when-not (and launch-observation (instance? Process process)
                 (identical? process observed-process)
                 (= (:pid launch-observation) (.pid ^Process process))
                 (not (.isAlive ^Process process)))
    (throw (ex-info "Worker exit has not been observed for this launch" {})))
  (let [exit (publish! run (assoc launch-observation :event :exit
                                  :exit-code (.exitValue ^Process process)
                                  :exit-observed-at (str (Instant/now))))]
    (when native-launch-sample
      (let [retired (native/retirement-sample native-launch-sample workspace)]
        (publish! run (native-record exit :native-retirement-observation retired))
        (publish! run (zfs-record exit :zfs-retirement-observation
                                  {:retirement (zfs/sample (:clone exit) (:workspace retired))}))))
    exit))
