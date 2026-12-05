(ns shard.native-worker-observation
  "Sample Linux wrapper and workspace identity at supervisor boundaries.
   Point observations are not continuous confinement or ZFS GUID proof."
  (:require [clojure.java.io :as io]
            [clojure.string :as str])
  (:import [java.nio.file Files LinkOption]
           [java.time Instant]))

(def ^:private no-follow (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))
(def ^:private follow (make-array LinkOption 0))

(defn- proc-path [pid entry]
  (.toPath (io/file "/proc" (str pid) entry)))

(defn- file-identity [path links]
  (let [attrs (Files/readAttributes path "unix:dev,ino" links)]
    {:device (get attrs "dev") :inode (get attrs "ino")}))

(defn- mount-field [s]
  (str/replace s #"\\([0-7]{3})" (fn [[_ octal]] (str (char (Integer/parseInt octal 8))))))

(defn- exact-mounts [path]
  (vec
    (keep (fn [line]
            (let [[left right] (str/split line #" - " 2)
                  fields (str/split left #" ")
                  tail (when right (str/split right #" "))]
              (when (and (<= 6 (count fields)) (<= 3 (count tail))
                         (= path (mount-field (nth fields 4))))
                {:mount-id (first fields) :device (nth fields 2)
                 :root (mount-field (nth fields 3)) :mountpoint path
                 :filesystem (first tail) :source (mount-field (second tail))})))
          (str/split-lines (Files/readString (proc-path "self" "mountinfo"))))))

(defn- namespace-id [pid]
  (str (Files/readSymbolicLink (proc-path pid "ns/mnt"))))

(defn- unavailable [reason]
  {:status :unavailable :reason reason :observed-at (str (Instant/now))})

(defn workspace-sample [workspace]
  (try
    (let [f (io/file workspace) path (.getAbsolutePath f) p (.toPath f)]
      (if-not (and (= path (.getCanonicalPath f)) (Files/isDirectory p no-follow))
        (unavailable :workspace-not-canonical-directory)
        (let [before (file-identity p no-follow)
              ns-before (namespace-id "self")
              mounts (exact-mounts path)
              after (file-identity p no-follow)]
          (if (and (= before after) (= mounts (exact-mounts path))
                   (= ns-before (namespace-id "self"))
                   (= path (.getCanonicalPath f)) (Files/isDirectory p no-follow))
            {:status :observed :observed-at (str (Instant/now))
             :path path :identity after :mount-namespace ns-before
             :exact-mounts mounts}
            (unavailable :workspace-changed-during-sample)))))
    (catch Exception _ (unavailable :workspace-observation-failed))))

(defn- start-ticks [pid]
  ;; comm may include whitespace and ')'; field 22 follows the last ')'.
  (let [stat (Files/readString (proc-path pid "stat"))
        i (.lastIndexOf stat ")")]
    (when (neg? i) (throw (ex-info "Malformed proc stat" {})))
    (Long/parseLong (nth (str/split (str/trim (subs stat (inc i))) #"\s+") 19))))

(defn process-sample [^Process process]
  (try
    (if-not (.isAlive process)
      (unavailable :wrapper-not-alive)
      (let [pid (.pid process) boot (str/trim (slurp "/proc/sys/kernel/random/boot_id"))
            start (start-ticks pid) ns-id (namespace-id pid)
            cwd-path (proc-path pid "cwd")
            cwd (str (Files/readSymbolicLink cwd-path))
            identity (file-identity cwd-path follow)]
        (if (and (.isAlive process) (= start (start-ticks pid))
                 (= ns-id (namespace-id pid))
                 (= cwd (str (Files/readSymbolicLink cwd-path)))
                 (= identity (file-identity cwd-path follow))
                 (= boot (str/trim (slurp "/proc/sys/kernel/random/boot_id")))
                 (not (str/blank? boot)) (pos? start) (.isAlive process))
          {:status :observed :observed-at (str (Instant/now))
           :pid pid :boot-id boot :start-ticks start :mount-namespace ns-id
           :cwd cwd :cwd-identity identity}
          (unavailable :wrapper-changed-during-sample))))
    (catch Exception _ (unavailable :wrapper-observation-failed))))

(defn- workspace-key [sample]
  (select-keys sample [:path :identity :mount-namespace :exact-mounts]))

(defn workspace-correspondence [a b]
  (cond (not= :observed (:status a) (:status b)) :unavailable
        (not= (workspace-key a) (workspace-key b)) :mismatch
        :else :matched))

(defn launch-sample [before workspace process]
  (let [child (process-sample process) after (workspace-sample workspace)]
    {:before before :after after :process child
     :workspace-correspondence (workspace-correspondence before after)
     :cwd-correspondence
     (cond (not= :observed (:status child) (:status after)) :unavailable
           (and (= (:cwd child) (:path after))
                (= (:cwd-identity child) (:identity after))
                (= (:mount-namespace child) (:mount-namespace after))) :matched
           :else :mismatch)
     :zfs-guid :not-observed :confinement :not-observed}))

(defn retirement-sample [launch workspace]
  (let [after (workspace-sample workspace)]
    {:workspace after
     :workspace-correspondence (workspace-correspondence (:after launch) after)
     :zfs-guid :not-observed :descendant-termination :not-observed}))
