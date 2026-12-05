(ns shard.worker-observation-test
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [shard.worker-observation :as observation])
  (:import [java.nio.file Files FileAlreadyExistsException]
           [java.nio.file.attribute FileAttribute]
           [java.time Instant]
           [java.util.concurrent TimeUnit]))

(defn- exercise! [run clone phase f]
  (let [requested-at (Instant/now)
        process (.start (ProcessBuilder. ["sh" "-c" "read value; exit 7"]))
        worker {:index 1 :phase phase :runtime :jvm
                :workspace (:mountpoint clone) :log (io/file run "worker.log")
                :process process}]
    (try
      (f worker requested-at)
      (finally
        (.destroyForcibly process)
        (.waitFor process 5 TimeUnit/SECONDS)))))

(deftest real-wrapper-launch-and-exit-observations
  (let [run (.toFile (Files/createTempDirectory "worker-observation-"
                                                (make-array FileAttribute 0)))
        clone {:dataset "pool/clone" :guid "123" :mountpoint (str run)
               :mounted? true}
        manifest {:inventory-sha256 "inventory"}
        read-record (fn [phase event]
                      (edn/read-string
                        (slurp (io/file run (str "worker-1-phase-" phase
                                                "-" (name event) ".edn")))))]
    (try
      (let [launches
            (mapv
              (fn [phase]
                (exercise! run clone phase
                  (fn [worker requested-at]
                    (let [process (:process worker)
                          bound (observation/record-launch! run manifest clone worker requested-at)
                          launch (read-record phase :launch)]
                      (is (identical? process (:process bound)))
                      (is (= launch (:launch-observation bound)))
                      (is (identical? process (:observed-process bound)))
                      (is (= :launch (:event launch)))
                      (is (= :worker-wrapper (:scope launch)))
                      (is (= clone (:clone launch)))
                      (is (= (.pid process) (:pid launch)))
                      (is (= phase (:phase launch)))
                      (is (= 1 (:clone-index launch)))
                      (is (= :jvm (:runtime launch)))
                      (is (= "inventory" (:inventory-sha256 launch)))
                      (is (= "worker.log" (:log launch)))
                      (is (= (str requested-at) (:launch-requested-at launch)))
                      (is (thrown? FileAlreadyExistsException
                                   (observation/record-launch! run manifest clone worker requested-at)))
                      (is (= launch (read-record phase :launch)))
                      (is (thrown? clojure.lang.ExceptionInfo
                                   (observation/record-exit! run bound)))
                      (is (not (.exists (io/file run (str "worker-1-phase-" phase "-exit.edn")))))
                      (.close (.getOutputStream process))
                      (is (.waitFor process 5 TimeUnit/SECONDS))
                      (is (thrown? clojure.lang.ExceptionInfo
                                   (observation/record-exit! run (dissoc bound :observed-process))))
                      (let [exit (observation/record-exit! run bound)]
                        (is (= 7 (:exit-code exit)))
                        (is (= :exit (:event exit)))
                        (is (= launch (-> exit (assoc :event :launch)
                                          (dissoc :exit-code :exit-observed-at))))
                        (is (= exit (read-record phase :exit)))
                        (is (thrown? FileAlreadyExistsException
                                     (observation/record-exit! run bound)))
                        (is (= exit (read-record phase :exit))))
                      launch))))
              [0 1])]
        (is (not= (:launch-id (first launches)) (:launch-id (second launches)))))
      (exercise! run clone 2
        (fn [worker requested-at]
          (is (thrown? clojure.lang.ExceptionInfo
                       (observation/record-launch! run manifest
                         (assoc clone :mountpoint "/wrong") worker requested-at)))
          (is (not (.exists (io/file run "worker-1-phase-2-launch.edn"))))))
      (finally
        (doseq [f (reverse (file-seq run))] (.delete f))))))

(deftest failed-publication-keeps-child-registered-for-cleanup
  (let [run (.toFile (Files/createTempDirectory "worker-registration-"
                                                (make-array FileAttribute 0)))
        clone {:mountpoint (str run)}
        manifest {:inventory-sha256 "inventory"}
        started (atom [])
        launch-file (io/file run "worker-1-phase-0-launch.edn")
        launch! (fn []
                  {:index 1 :phase 0 :runtime :jvm :workspace (str run)
                   :log (io/file run "worker-1.log")
                   :process (.start (ProcessBuilder. ["sh" "-c" "read value"]))})]
    (try
      (is (thrown? clojure.lang.ExceptionInfo
                   (observation/launch-registered! run manifest clone started
                     #(throw (ex-info "Could not start" {})))))
      (is (empty? @started))
      (is (not (.exists launch-file)))
      (let [bound (observation/launch-registered! run manifest clone started launch!)]
        (is (= 1 (count @started)))
        (is (identical? (:process bound) (:process (first @started))))
        (is (.exists launch-file))
        (let [original (slurp launch-file)]
          (is (thrown? FileAlreadyExistsException
                       (observation/launch-registered! run manifest clone started launch!)))
          (is (= original (slurp launch-file)))
          (is (= 2 (count @started)))
          (is (every? #(.isAlive ^Process (:process %)) @started))))
      (finally
        (doseq [{:keys [process]} @started]
          (.destroyForcibly ^Process process)
          (.waitFor ^Process process 5 TimeUnit/SECONDS))
        (doseq [f (reverse (file-seq run))] (.delete f))))))
