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
(def ^:dynamic *execution* nil)
(def ^:private digest-pattern #"[0-9a-f]{64}")
(def ^:private job-pattern #"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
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
    (Files/createDirectory (.toPath (io/file (str p "-bindings"))) (make-array FileAttribute 0))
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

(defn- phase-identity! [directory]
  (let [dir (directory! directory)
        [_ index phase] (re-matches #"worker-([1-9][0-9]*)-phase-(0|[1-9][0-9]*)-custody" (str (.getFileName dir)))]
    (demand! (and index phase) "Invalid custody phase directory" {:directory directory})
    {:run-directory (str (.getParent dir))
     :clone-index (Long/parseLong index) :phase (Long/parseLong phase)}))

(defn- boot-id! []
  (let [id (str/trim (Files/readString (.toPath (io/file "/proc/sys/kernel/random/boot_id"))))]
    (demand! (re-matches uuid-pattern id) "Invalid host boot identity" {})
    id))

(defn- valid-id? [id] (and (string? id) (re-matches job-pattern id)))
(defn- digest? [d] (and (string? d) (re-matches digest-pattern d)))

(defn subprocess-execution [run manifest job worker-id start]
  (let [dispatch {:format :shard/job-start :version 1
                  :inventory-sha256 (:inventory-sha256 manifest)
                  :id (:id job) :runtime (:runtime job) :worker-id worker-id
                  :started-at (str start) :timeout-ms (:timeout-ms job)}]
    {:kind :subprocess :run-directory (.getCanonicalPath (io/file run))
     :runtime (:runtime job) :inventory-sha256 (:inventory-sha256 manifest)
     :worker-id worker-id :dispatch dispatch}))

(defn- verify-execution! [directory wrapper-pid execution]
  (let [{:keys [run-directory]} (phase-identity! directory)
        {:keys [kind runtime inventory-sha256 worker-id dispatch session]} execution]
    (demand! (and (= run-directory (:run-directory execution)) (keyword? runtime)
                  (digest? inventory-sha256) (valid-id? worker-id))
             "Invalid execution binding" {:execution execution})
    (case kind
      :subprocess
      (let [id (:id dispatch)]
        (demand! (and (= #{:kind :run-directory :runtime :inventory-sha256 :worker-id :dispatch} (set (keys execution)))
                      (valid-id? id)
                      (= #{:format :version :inventory-sha256 :id :runtime :worker-id :started-at :timeout-ms} (set (keys dispatch)))
                      (= :shard/job-start (:format dispatch)) (= 1 (:version dispatch))
                      (= inventory-sha256 (:inventory-sha256 dispatch))
                      (= runtime (:runtime dispatch)) (= worker-id (:worker-id dispatch)))
                 "Invalid subprocess dispatch binding" {:execution execution})
        (let [claim (directory! (str (io/file run-directory "claims" id)))]
          (demand! (= dispatch (read-record! (.resolve ^Path claim "start.edn")))
                   "Namespace dispatch start disagrees with original" {:id id})
          (demand! (= {:format :shard/job-session :version 1 :pid wrapper-pid}
                      (read-record! (.resolve ^Path claim "session.edn")))
                   "Namespace dispatch wrapper disagrees with original" {:id id})))
      :persistent-jvm
      (demand! (and (= #{:kind :run-directory :runtime :inventory-sha256 :worker-id :session} (set (keys execution)))
                    (= #{:session-id :worker-id :runtime-fingerprint} (set (keys session)))
                    (valid-id? (:session-id session)) (= worker-id (:worker-id session))
                    (digest? (:runtime-fingerprint session)))
               "Invalid persistent JVM session binding" {:execution execution})
      (demand! false "Unknown namespace execution binding" {:execution execution}))))

(defn register! [watcher wrapper-pid]
  (when-let [directory (phase-directory)]
    (verify-execution! directory wrapper-pid *execution*)
    (let [id (str (UUID/randomUUID))
          record (merge (select-keys watcher [:init-pid :init-start-ticks :namespace])
                        {:format :shard/namespace-custody :version 1 :event :pin
                         :id id :owner-pid (.pid (java.lang.ProcessHandle/current))
                         :watcher-pid (.pid ^Process (:process watcher))})
          binding (merge (phase-identity! directory)
                         {:format :shard/namespace-execution-binding :version 1
                          :pin record :wrapper-pid wrapper-pid :boot-id (boot-id!)
                          :bound-at (str (java.time.Instant/now)) :execution *execution*})]
      (publish! directory id :pin record)
      (publish! (str directory "-bindings") id :binding binding)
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

(defn- binding-inventory! [directory]
  (let [dir (directory! (str directory "-bindings"))
        entries (.listFiles (.toFile dir))]
    (demand! (some? entries) "Cannot list execution bindings" {:directory (str dir)})
    (into (sorted-map)
          (map (fn [f]
                 (let [[_ id] (re-matches #"([0-9a-f-]{36})-binding\.edn" (.getName f))]
                   (demand! (and id (re-matches uuid-pattern id)) "Unexpected execution binding" {:file (str f)})
                   [id (read-record! (.toPath f))]))) entries)))

(defn- verify-binding! [worker pin binding]
  (let [{:keys [custody-dir index phase runtime inventory-sha256 execution-kind]} worker
        execution (:execution binding)]
    (demand! (and (= #{:run-directory :clone-index :phase :format :version :pin :wrapper-pid :boot-id :bound-at :execution}
                    (set (keys binding)))
                  (= :shard/namespace-execution-binding (:format binding)) (= 1 (:version binding))
                  (= (phase-identity! custody-dir) (select-keys binding [:run-directory :clone-index :phase]))
                  (= index (:clone-index binding)) (= phase (:phase binding))
                  (= pin (:pin binding)) (= (boot-id!) (:boot-id binding))
                  (= runtime (:runtime execution)) (= inventory-sha256 (:inventory-sha256 execution))
                  (= execution-kind (:kind execution))
                  (integer? (:wrapper-pid binding)) (<= 1 (:wrapper-pid binding) 2147483647)
                  (try (java.time.Instant/parse (:bound-at binding)) true (catch Exception _ false)))
             "Namespace execution binding mismatch" {:id (:id pin)})
    (verify-execution! custody-dir (:wrapper-pid binding) execution)))

(defn verify-phase!
  "After the original worker exits, independently reconcile every released
   namespace and check the original init is no longer live in host /proc.
   Missing retirement never authorizes clone handoff. Empty idle phases
   are permitted; the worker cannot release a payload without registration."
  [{:keys [custody-dir ^Process process] :as worker}]
  (demand! (and custody-dir process (not (.isAlive process)))
           "Worker namespace custody not ready for reconciliation" {})
  (let [dir (directory! custody-dir) before (inventory! dir)
        ids (set (map first (keys before))) owner (.pid process)
        bindings (binding-inventory! custody-dir)]
    (doseq [id ids]
      (let [pin (get before [id "pin"]) retired (get before [id "retired"])]
        (demand! (and pin (valid-pin? pin id owner) (= retired (assoc pin :event :retired))
                      (init-retired? pin))
                 "Unresolved namespace custody; clone retained" {:id id :directory custody-dir})))
    (demand! (= ids (set (keys bindings))) "Missing or extra namespace execution binding"
             {:directory custody-dir})
    (doseq [id ids] (verify-binding! worker (get before [id "pin"]) (get bindings id)))
    (let [subjects (map (fn [[_ {:keys [execution]}]]
                          (case (:kind execution)
                            :subprocess [:job (get-in execution [:dispatch :id])]
                            :persistent-jvm [:session (get-in execution [:session :session-id])])) bindings)]
      (demand! (= (count subjects) (count (distinct subjects))) "Duplicate namespace execution subject"
               {:directory custody-dir}))
    (demand! (= bindings (binding-inventory! custody-dir)) "Namespace execution bindings changed"
             {:directory custody-dir})
    (demand! (= before (inventory! dir)) "Namespace custody records changed during reconciliation"
             {:directory custody-dir})
    {:status :records-reconciled :count (count ids)}))
