(ns shard.zfs-worker-observation-test
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [shard.native-worker-observation :as native]
            [shard.worker-observation :as observation]
            [shard.zfs-worker-observation :as zfs])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent TimeUnit]))

(def ^:private clone {:dataset "pool/clone" :mountpoint "/recorded/clone" :guid "18446744073709551615"})
(def ^:private workspace
  {:status :observed :path (:mountpoint clone) :identity {:device 2 :inode 3}
   :mount-namespace "mnt:[4]" :exact-mounts [{:mountpoint (:mountpoint clone)
                                           :mount-id "10" :device "0:2" :root "/"
                                           :filesystem "zfs" :source (:dataset clone)}]})
(def ^:private query-var (ns-resolve 'shard.zfs-worker-observation 'query-guid))
(def ^:private parse-row (deref (ns-resolve 'shard.zfs-worker-observation 'parse-guid)))
(def ^:private command-output (deref (ns-resolve 'shard.zfs-worker-observation 'command-output)))

(deftest exact-unsigned-guid-and-bounded-command
  (let [row (str "pool/clone\tguid\t" (:guid clone))]
    (is (= (:guid clone) (parse-row (:dataset clone) row)))
    (is (= (:guid clone) (parse-row (:dataset clone) (str row "\n"))))
    (doseq [bad ["pool/other\tguid\t1" "pool/clone\torigin\t1" "pool/clone\tguid\t0"
                 "pool/clone\tguid\t01" "pool/clone\tguid\t-1" "pool/clone\tguid\t18446744073709551616"
                 (str row "\n" row) (str row "\n\n") (str row "\tlocal") (str row " ")]]
      (is (nil? (parse-row (:dataset clone) bad))))
    (is (= row (command-output ["printf" "%s" row] 1000)))
    (is (nil? (command-output ["sh" "-c" "printf wrong; exit 7"] 1000)))
    (is (nil? (command-output ["sleep" "5"] 50)))))

(deftest guid-observation-requires-exact-mount-and-stable-workspace
  (let [queries (atom [])
        observe (fn [assignment before guid after]
                  (with-redefs-fn {query-var (fn [dataset] (swap! queries conj dataset) guid)
                                    #'native/workspace-sample (constantly after)}
                    #(zfs/sample assignment before)))]
    (let [r (observe clone workspace (:guid clone) workspace)]
      (is (= :matched (:status r)))
      (is (= (:guid clone) (:expected-guid r) (:observed-guid r)))
      (is (= workspace (:before r) (:after r)))
      (is (= [(:dataset clone)] @queries)))
    (is (= :guid-mismatch (:reason (observe clone workspace "1" workspace))))
    (is (= :guid-unobserved (:reason (observe clone workspace nil workspace))))
    (is (= :workspace-unobserved (:reason (observe clone workspace (:guid clone) {:status :unavailable}))))
    (doseq [after [(assoc-in workspace [:identity :inode] 8)
                   (assoc-in workspace [:exact-mounts 0 :mount-id] "11")
                   (assoc-in workspace [:exact-mounts 0 :source] "pool/other")]]
      (is (= :mismatch (:status (observe clone workspace (:guid clone) after)))))
    (reset! queries [])
    (doseq [[assignment before] [[(assoc clone :dataset "-invalid") workspace]
                                  [(assoc clone :guid "unknown") workspace]
                                  [clone (assoc workspace :exact-mounts [])]
                                  [clone (assoc-in workspace [:exact-mounts 0 :filesystem] "ext4")]
                                  [clone (assoc-in workspace [:exact-mounts 0 :source] "pool/other")]
                                  [clone (update workspace :exact-mounts into (:exact-mounts workspace))]
                                  [clone (assoc-in workspace [:exact-mounts 0 :root] "/subtree")]
                                  [clone {:status :unavailable}]]]
      (is (= :unavailable (:status (observe assignment before (:guid clone) workspace)))))
    (is (empty? @queries))))

(deftest real-supervisor-publishes-separate-unavailable-records-on-non-zfs
  (let [root (.toFile (Files/createTempDirectory "zfs-observations-" (make-array FileAttribute 0)))
        run (io/file root "run") work (io/file root "work") started (atom [])
        assignment (assoc clone :mountpoint (str work))
        record #(edn/read-string (slurp (io/file run (str "worker-1-phase-0-" (name %) ".edn"))))]
    (try
      (.mkdir run) (.mkdir work)
      (let [bound (observation/launch-registered! run {:inventory-sha256 "test"} assignment started
                    #(hash-map :index 1 :phase 0 :runtime :jvm :workspace (str work)
                               :log (io/file run "worker-1.log")
                               :process (.start (doto (ProcessBuilder. ["sh" "-c" "read value"])
                                                  (.directory work)))))
            p (:process bound) l (record :launch) z (record :zfs-launch-observation)]
        (is (= :shard/zfs-wrapper-observation (:format z)))
        (is (= :dataset-boundary-samples (:scope z)))
        (is (= (:launch-id l) (:launch-id z)))
        (is (= assignment (:clone z)))
        (is (= :unavailable (get-in z [:sample :before :status]) (get-in z [:sample :after :status])))
        (is (= :not-observed (get-in (record :native-launch-observation) [:sample :zfs-guid])))
        (.close (.getOutputStream p))
        (is (.waitFor p 5 TimeUnit/SECONDS))
        (let [e (observation/record-exit! run bound) r (record :zfs-retirement-observation)]
          (is (= (:launch-id l) (:launch-id e) (:launch-id r)))
          (is (= (:exit-observed-at e) (:exit-observed-at r)))
          (is (= :unavailable (get-in r [:sample :retirement :status])))))
      (finally
        (doseq [{:keys [process]} @started]
          (.destroyForcibly ^Process process) (.waitFor ^Process process 5 TimeUnit/SECONDS))
        (doseq [f (reverse (file-seq root))] (.delete f))))))
