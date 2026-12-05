(ns shard.native-worker-observation-test
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [shard.native-worker-observation :as native]
            [shard.worker-observation :as observation])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent TimeUnit]))

(defn- temp-dir []
  (.toFile (Files/createTempDirectory "native-worker-" (make-array FileAttribute 0))))

(defn- read-record [run event]
  (edn/read-string (slurp (io/file run (str "worker-1-phase-0-" (name event) ".edn")))))

(deftest supervisor-samples-real-child-and-detects-replaced-directory
  (let [root (temp-dir) run (io/file root "run") workspace (io/file root "work space")
        moved (io/file root "moved") started (atom [])
        clone {:mountpoint (str workspace) :dataset "fixture/clone" :guid "unverified"}
        manifest {:inventory-sha256 "fixture"}]
    (try
      (is (.mkdir run)) (is (.mkdir workspace))
      (let [bound (observation/launch-registered! run manifest clone started
                    (fn [] {:index 1 :phase 0 :runtime :jvm :workspace (str workspace)
                            :log (io/file run "worker-1.log")
                            :process (.start (doto (ProcessBuilder. ["sh" "-c" "read value"])
                                               (.directory workspace)))}))
            process (:process bound)
            launch (read-record run :launch)
            record (read-record run :native-launch-observation)
            {:keys [before after] child :process :as sample} (:sample record)]
        (is (= :shard/native-wrapper-observation (:format record)))
        (is (= :wrapper-boundary-samples (:scope record)))
        (is (= (:launch-id launch) (:launch-id record)))
        (is (= (:pid launch) (:pid record) (.pid process) (:pid child)))
        (is (= clone (:clone record)))
        (is (= "fixture" (:inventory-sha256 record)))
        (is (= :observed (:status before) (:status after) (:status child)))
        (is (= :matched (:workspace-correspondence sample) (:cwd-correspondence sample)))
        (is (= (str workspace) (:cwd child) (:path after)))
        (is (= (:identity before) (:identity after) (:cwd-identity child)))
        (is (= (:mount-namespace after) (:mount-namespace child)))
        (is (pos? (:start-ticks child)))
        (is (string? (:boot-id child)))
        (is (= :not-observed (:zfs-guid sample) (:confinement sample)))
        (is (= :matched (:workspace-correspondence (native/retirement-sample sample workspace))))
        (is (= (:start-ticks child) (:start-ticks (native/process-sample process))))
        (is (.renameTo workspace moved))
        (is (.mkdir workspace))
        (let [replaced (native/launch-sample before workspace process)]
          (is (= :mismatch (:workspace-correspondence replaced)))
          (is (= :mismatch (:cwd-correspondence replaced))))
        (.close (.getOutputStream process))
        (is (.waitFor process 5 TimeUnit/SECONDS))
        (is (= :unavailable (:status (native/process-sample process))))
        (let [exit (observation/record-exit! run bound)
              retired (read-record run :native-retirement-observation)]
          (is (= (:launch-id launch) (:launch-id retired)))
          (is (= (:exit-code exit) (:exit-code retired)))
          (is (= (:exit-observed-at exit) (:exit-observed-at retired)))
          (is (= :mismatch (get-in retired [:sample :workspace-correspondence])))
          (is (= :not-observed (get-in retired [:sample :descendant-termination])))
          (is (= :not-observed (get-in retired [:sample :zfs-guid])))))
      (finally
        (doseq [{:keys [process]} @started]
          (.destroyForcibly ^Process process) (.waitFor ^Process process 5 TimeUnit/SECONDS))
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest missing-and-linked-workspaces-remain-unavailable
  (let [root (temp-dir) target (io/file root "target") link (io/file root "link")]
    (try
      (is (= :unavailable (:status (native/workspace-sample target))))
      (is (.mkdir target))
      (Files/createSymbolicLink (.toPath link) (.toPath target) (make-array FileAttribute 0))
      (is (= :unavailable (:status (native/workspace-sample link))))
      (is (= :unavailable (native/workspace-correspondence (native/workspace-sample link)
                                                         (native/workspace-sample target))))
      (let [root-sample (native/workspace-sample "/")]
        (is (= :observed (:status root-sample)))
        (is (some #(= "/" (:mountpoint %)) (:exact-mounts root-sample))))
      (finally (.delete link) (.delete target) (.delete root)))))
