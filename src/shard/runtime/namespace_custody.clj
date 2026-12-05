(ns shard.runtime.namespace-custody
  "Supervisor-owned phase records for namespace release and retirement.
   These are retained observations, not a second kernel custody capability."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str])
  (:import [java.io PushbackReader StringReader]
           [java.nio.file Files Path LinkOption FileAlreadyExistsException NoSuchFileException]
           [java.nio.file.attribute FileAttribute]
           [java.util UUID]))

(def environment-key "SHARD_NAMESPACE_CUSTODY_DIR")
(def ^:private no-follow (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))
(def ^:private uuid-pattern #"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
(def ^:private filename-pattern #"([0-9a-f-]{36})-(pin|retired)\.edn")

(defn- demand! [ok message data]
  (when-not ok (throw (ex-info message (assoc data :reason :namespace-custody-unverified)))))

(defn- directory! [directory]
  (let [p (.toPath (io/file directory))]
    (demand! (and (.isAbsolute p) (Files/isDirectory p no-follow)
                  (= p (.toRealPath p (make-array LinkOption 0))))
             "Unsafe namespace custody directory; clone retained" {:directory (str p)})
    p))

(defn create-phase! [run index phase]
  (let [root (.getCanonicalFile (io/file run))
        p (.toPath (io/file root (str "worker-" index "-phase-" phase "-custody")))]
    (Files/createDirectory p (make-array FileAttribute 0))
    (str (directory! (str p)))))

(defn phase-directory [] (System/getenv environment-key))

(defn- read-record! [^Path path]
  (demand! (and (Files/isRegularFile path no-follow) (<= (Files/size path) 8192))
           "Unsafe namespace custody record" {:path (str path)})
  (with-open [reader (PushbackReader. (StringReader. (Files/readString path)))]
    (let [record (edn/read {:eof ::eof} reader)]
      (demand! (and (map? record) (= ::eof (edn/read {:eof ::eof} reader)))
               "Invalid namespace custody record" {:path (str path)})
      record)))

(defn- publish! [directory id event record]
  (let [dir (directory! directory)
        dest (.resolve dir (str id "-" (name event) ".edn"))
        tmp (Files/createTempFile dir ".custody-" ".tmp" (make-array FileAttribute 0))]
    (try
      (spit (.toFile tmp) (pr-str record))
      (try (Files/createLink dest tmp)
           (catch FileAlreadyExistsException _
             (demand! (= record (read-record! dest)) "Conflicting namespace custody record"
                      {:path (str dest)})))
      (finally (Files/deleteIfExists tmp)))))

(defn register! [watcher]
  (when-let [directory (phase-directory)]
    (let [id (str (UUID/randomUUID))
          record (merge (select-keys watcher [:init-pid :init-start-ticks :namespace])
                        {:format :shard/namespace-custody :version 1 :event :pin
                         :id id :owner-pid (.pid (java.lang.ProcessHandle/current))
                         :watcher-pid (.pid ^Process (:process watcher))})]
      (publish! directory id :pin record)
      {:directory directory :record record})))

(defn retire! [{:keys [directory record]}]
  (when record
    (publish! directory (:id record) :retired (assoc record :event :retired))))

(defn- valid-pin? [record id owner]
  (and (= #{:format :version :event :id :owner-pid :watcher-pid :init-pid :init-start-ticks :namespace}
          (set (keys record)))
       (= :shard/namespace-custody (:format record)) (= 1 (:version record))
       (= :pin (:event record)) (= id (:id record)) (= owner (:owner-pid record))
       (every? #(and (integer? %) (<= 1 % 2147483647))
               [(:init-pid record) (:watcher-pid record) (:owner-pid record)])
       (string? (:init-start-ticks record)) (re-matches #"[0-9]+" (:init-start-ticks record))
       (string? (:namespace record)) (re-matches #"pid:\[[0-9]+\]" (:namespace record))))

(defn- init-retired? [{:keys [init-pid init-start-ticks]}]
  (try
    (let [stat (Files/readString (.toPath (io/file "/proc" (str init-pid) "stat")))
          i (.lastIndexOf stat ")")
          fields (when (pos? i) (str/split (subs stat (+ i 2)) #"\s+"))]
      (demand! (>= (count fields) 20) "Cannot inspect namespace init" {:pid init-pid})
      (or (not= init-start-ticks (nth fields 19)) (#{"Z" "X"} (first fields))))
    (catch NoSuchFileException _ true)))

(defn- inventory! [^Path dir]
  (let [entries (.listFiles (.toFile dir))]
    (demand! (some? entries) "Cannot list namespace custody records" {:directory (str dir)})
    (into (sorted-map)
          (map (fn [f]
                 (let [name (.getName f) [_ id event] (re-matches filename-pattern name)]
                   (demand! (and id (re-matches uuid-pattern id)) "Unexpected namespace custody entry" {:file name})
                   [[id event] (read-record! (.toPath f))]))) entries)))

(defn verify-phase!
  "After the original worker exits, independently reconcile every released
   namespace and check the original init is no longer live in host /proc.
   Missing retirement never authorizes clone handoff. Empty idle phases
   are permitted; the worker cannot release a payload without registration."
  [{:keys [custody-dir ^Process process]}]
  (demand! (and custody-dir process (not (.isAlive process)))
           "Worker namespace custody not ready for reconciliation" {})
  (let [dir (directory! custody-dir) before (inventory! dir)
        ids (set (map first (keys before))) owner (.pid process)]
    (doseq [id ids]
      (let [pin (get before [id "pin"]) retired (get before [id "retired"])]
        (demand! (and pin (valid-pin? pin id owner) (= retired (assoc pin :event :retired))
                      (init-retired? pin))
                 "Unresolved namespace custody; clone retained" {:id id :directory custody-dir})))
    (demand! (= before (inventory! dir)) "Namespace custody records changed during reconciliation"
             {:directory custody-dir})
    {:status :records-reconciled :count (count ids)}))
