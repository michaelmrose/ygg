(ns shard.zfs-worker-observation
  "Read the assigned ZFS filesystem GUID at wrapper boundaries. Point samples
   do not establish continuous mount custody or authenticate retained records."
  (:require [clojure.string :as str]
            [shard.native-worker-observation :as native])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.lang ProcessBuilder ProcessBuilder$Redirect]
           [java.time Instant]
           [java.util.concurrent TimeUnit]))

(def ^:private safe-dataset #"[A-Za-z0-9][A-Za-z0-9_.:-]*(/[A-Za-z0-9][A-Za-z0-9_.:-]*)*")

(defn- guid? [value]
  (and (string? value) (re-matches #"[1-9][0-9]{0,19}" value)
       (try (do (Long/parseUnsignedLong value) true)
            (catch NumberFormatException _ false))))

(defn- parse-guid [dataset output]
  ;; Exact machine-readable row; reject extra properties, datasets or text.
  (let [[name property value :as row] (str/split (str/replace output #"\r?\n\z" "") #"\t" -1)]
    (when (and (= 3 (count row)) (= dataset name) (= "guid" property) (guid? value))
      value)))

(defn- command-output [argv timeout-ms]
  (let [log (Files/createTempFile "shard-zfs-guid-" ".txt" (make-array FileAttribute 0))]
    (try
      (let [builder (doto (ProcessBuilder. ^java.util.List argv)
                      (.redirectErrorStream true)
                      (.redirectOutput (ProcessBuilder$Redirect/to (.toFile log))))
            process (.start builder)]
        (try
          (when (and (.waitFor process timeout-ms TimeUnit/MILLISECONDS)
                     (zero? (.exitValue process)) (<= (Files/size log) 4096))
            (Files/readString log))
          (finally
            (when (.isAlive process)
              (.destroyForcibly process)
              (.waitFor process 1000 TimeUnit/MILLISECONDS)))))
      (finally (Files/deleteIfExists log)))))

(defn- query-guid [dataset]
  (try
    (some->> (command-output ["zfs" "get" "-Hp" "-o" "name,property,value" "guid" dataset] 5000)
             (parse-guid dataset))
    (catch InterruptedException e (throw e))
    (catch Exception _ nil)))

(defn- assigned-mount? [{:keys [dataset mountpoint]} workspace]
  (let [mounts (:exact-mounts workspace) mount (first mounts)]
    (and (= :observed (:status workspace)) (= mountpoint (:path workspace))
         (= 1 (count mounts)) (= mountpoint (:mountpoint mount))
         (= "zfs" (:filesystem mount)) (= dataset (:source mount)) (= "/" (:root mount)))))

(defn sample
  "Use the actual supervisor workspace sample, query a read-only ZFS property
   and reobserve the workspace. Missing evidence remains explicitly unavailable."
  [{:keys [dataset guid mountpoint] :as clone} before]
  (let [eligible? (and (string? dataset) (re-matches safe-dataset dataset)
                       (guid? guid) (assigned-mount? clone before))
        observed (when eligible? (query-guid dataset))
        after (when eligible? (native/workspace-sample mountpoint))
        status (cond
                 (not eligible?) :unavailable
                 (not= :observed (:status after)) :unavailable
                 (not= :matched (native/workspace-correspondence before after)) :mismatch
                 (not (assigned-mount? clone after)) :mismatch
                 (nil? observed) :unavailable
                 (not= guid observed) :mismatch
                 :else :matched)
        reason (cond
                 (not eligible?) :assignment-or-mount-unobserved
                 (not= :observed (:status after)) :workspace-unobserved
                 (not= :matched (native/workspace-correspondence before after)) :workspace-changed
                 (not (assigned-mount? clone after)) :mount-changed
                 (nil? observed) :guid-unobserved
                 (not= guid observed) :guid-mismatch
                 :else :assigned-guid-matched)]
    {:status status :reason reason :dataset dataset :expected-guid guid
     :observed-guid observed :before before :after after
     :observed-at (str (Instant/now))}))
