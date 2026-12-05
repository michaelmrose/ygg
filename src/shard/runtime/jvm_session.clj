(ns shard.runtime.jvm-session
  "Host-side, supervised persistent JVM session for test-only or admitted execution.

  A host launches ONE JVM, accepts its connection on a private Unix-domain
  socket, validates the launch handshake and then runs several independently
  identified test namespaces over that SAME process. This namespace NEVER
  claims jobs or reports a run as complete: Shard's external supervisor owns
  the immutable inventory, atomic claims, scheduling, logs and reconciliation.

  In production, start! requires a complete :admission configuration. It
  executes the native admission probe, starts precisely the validated
  Bubblewrap/setsid invocation, checks process-group and namespace PID
  correspondence, and supervises the entire process group. No production
  bypass through :test-only? is allowed by the Shard CLI.

  Per-command timeout, socket corruption, unexpected EOF and shutdown failure
  POISON the session. If group cleanup cannot be verified, the session remains
  unsafe for workspace cleanup and the exception is retained."
  (:refer-clojure :exclude [run!])
  (:require [clojure.string :as str]
            [shard.protocol :as protocol]
            [shard.runtime.admission :as admission]
            [shard.runtime.pid-namespace :as pid-namespace]
            [shard.runtime.namespace-custody :as namespace-custody])
  (:import [java.io File InputStream OutputStream]
           [java.nio.charset StandardCharsets]
           [java.net StandardProtocolFamily UnixDomainSocketAddress]
           [java.nio.channels Channels ServerSocketChannel SocketChannel]
           [java.nio.file Files Path LinkOption]
           [java.nio.file.attribute PosixFilePermission]
           [java.util.concurrent TimeUnit]
           [java.lang ProcessBuilder$Redirect]))

(def ^:private default-startup-ms 20000)
(def ^:private default-shutdown-ms 10000)
(def ^:private timeout-value ::timed-out)

(defn- refuse!
  ([reason message] (refuse! reason message {}))
  ([reason message details]
   (throw (ex-info message (assoc details :shard.runtime.jvm-session/reason reason)))))

(defn- require-valid! [condition reason message]
  (when-not condition (refuse! reason message)))

(defn- pos-ms! [value name]
  (require-valid! (and (integer? value) (<= 1 value 86400000))
                  :configuration (str name " must be a positive bounded integer"))
  (long value))

(defn- path! [value name]
  (require-valid! (or (string? value) (instance? Path value) (instance? File value))
                  :configuration (str name " must be a path"))
  (.toAbsolutePath (cond
                     (instance? Path value) value
                     (instance? File value) (.toPath ^File value)
                     :else (Path/of ^String value (make-array String 0)))))

(defn- close-quietly! [closeable]
  (when closeable
    (try (.close ^java.lang.AutoCloseable closeable)
         (catch Exception _ nil))))

(def ^:private no-follow (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))
(def ^:private namespace-names ["user" "ipc" "pid" "net" "mnt"])

(defn- host-ns [name]
  (str (Files/readSymbolicLink
        (Path/of (str "/proc/self/ns/" name) (make-array String 0)))))

(defn- proc-details [pid]
  (let [base (Path/of (str "/proc/" pid) (make-array String 0))
        stat (.resolve base "stat")
        status (.resolve base "status")]
    (try
      (let [raw (Files/readString stat)
            i (.lastIndexOf raw ")")
            _ (require-valid! (pos? i) :proc-unavailable "Malformed process status")
            fields (str/split (subs raw (+ i 2)) #"\s+")
            _ (require-valid! (>= (count fields) 20) :proc-unavailable "Malformed process group")
            text (Files/readString status)
            pid-line (some #(when (str/starts-with? % "NSpid:") %)
                           (str/split-lines text))
            ns-pids (when pid-line
                      (mapv #(Long/parseLong %)
                            (re-seq #"[0-9]+" pid-line)))]
        {:pid (long pid) :state (first fields)
         :pgid (Long/parseLong (nth fields 2))
         :start-ticks (nth fields 19)
         :ns-pids ns-pids :base base})
      (catch java.nio.file.NoSuchFileException _ nil)
      (catch java.io.IOException e
        (if (Files/exists stat no-follow)
          (refuse! :proc-unavailable "Cannot inspect process status"
                   {:pid pid :cause (.getMessage e)})
          nil)))))

(defn- group-members! [pgid]
  (let [entries (.listFiles (File. "/proc"))]
    (require-valid! (some? entries) :proc-unavailable "Cannot enumerate /proc")
    (into [] (keep (fn [^File f]
                     (when (re-matches #"[0-9]+" (.getName f))
                       (when-let [details (proc-details (Long/parseLong (.getName f)))]
                         (when (and (= pgid (:pgid details))
                                    (not (#{"Z" "X"} (:state details))))
                           details))))) entries)))

(def ^:private group-pidfd-script
  ;; Pin all observed identities before delivering any signal. A pidfd
  ;; never retargets a recycled PID. Keep the leader until last; refuse
  ;; if it is lost before a later delivery. Membership is still sampled.
  (str "import os, select, signal, sys\n"
       "kind, pgid, *args = sys.argv[1:]\n"
       "pgid = int(pgid)\n"
       "sig = {'TERM': signal.SIGTERM, 'KILL': signal.SIGKILL}[kind]\n"
       "targets = [(int(args[i]), args[i+1]) for i in range(0, len(args), 2)]\n"
       "assert targets and targets[-1][0] == pgid\n"
       "assert len({pid for pid, _ in targets}) == len(targets)\n"
       "handles = []\n"
       "def verify(pid, ticks, fd):\n"
       "    poller = select.poll()\n"
       "    poller.register(fd, select.POLLIN)\n"
       "    if poller.poll(0): raise RuntimeError('Process exited')\n"
       "    with open('/proc/%d/stat' % pid) as f:\n"
       "        fields = f.read().rsplit(')', 1)[1].split()\n"
       "    if fields[19] != ticks or int(fields[2]) != pgid or fields[0] in ('Z', 'X'):\n"
       "        raise RuntimeError('Process identity or membership changed')\n"
       "    if poller.poll(0): raise RuntimeError('Process exited during observation')\n"
       "try:\n"
       "    for pid, ticks in targets:\n"
       "        fd = os.pidfd_open(pid)\n"
       "        handles.append((pid, ticks, fd))\n"
       "        verify(pid, ticks, fd)\n"
       "    leader = handles[-1]\n"
       "    for target in handles:\n"
       "        verify(*leader)\n"
       "        verify(*target)\n"
       "        signal.pidfd_send_signal(target[2], sig)\n"
       "finally:\n"
       "    for _, _, fd in handles: os.close(fd)\n"))

(defn- signal-group! [signal leader]
  (let [pgid (:pgid leader)
        members (group-members! pgid)
        identity #(select-keys % [:pid :pgid :start-ticks])
        observed (some #(when (= pgid (:pid %)) (identity %)) members)]
    (require-valid! (= leader observed) :termination-unverified
                    "Sandbox group leader missing from delivery snapshot")
    (let [targets (conj (vec (remove #(= pgid (:pid %)) members)) leader)
          argv (into ["python3" "-I" "-c" group-pidfd-script signal (str pgid)]
                     (mapcat (fn [{:keys [pid start-ticks]}] [(str pid) start-ticks]) targets))]
      (try
        (let [builder (doto (ProcessBuilder. ^java.util.List argv)
                        (.redirectErrorStream true)
                        (.redirectOutput ProcessBuilder$Redirect/INHERIT))
              helper (.start builder)]
          (try
            (require-valid! (and (.waitFor helper 3 TimeUnit/SECONDS)
                                 (zero? (.exitValue helper)))
                            :termination-unverified "Pidfd group delivery failed; refusing numeric fallback")
            (finally
              (when (.isAlive helper)
                (.destroyForcibly helper)
                (.waitFor helper 1 TimeUnit/SECONDS)))))
        (catch clojure.lang.ExceptionInfo ex (throw ex))
        (catch Exception ex
          (refuse! :termination-unverified "Pidfd group delivery unavailable; refusing numeric fallback"
                   {:cause (.getMessage ex)}))))))

(defn- live-group-leader [^Process process]
  (when (.isAlive process)
    (let [pid (.pid process)
          details (proc-details pid)]
      (when (and details (= pid (:pgid details))
                 (not (#{"Z" "X"} (:state details)))
                 (.isAlive process))
        (select-keys details [:pid :pgid :start-ticks])))))

(defn- verify-group-leader! [^Process process]
  ;; setsid may not have execed when ProcessBuilder.start returns.
  (loop [attempt 0]
    (if-let [leader (live-group-leader process)]
      leader
      (if (or (not (.isAlive process)) (>= attempt 100))
        (refuse! :group-unverified
                 "Bubblewrap wrapper did not establish its own process group"
                 {:pid (.pid process)})
        (do (Thread/sleep 10) (recur (inc attempt)))))))

(defn- signal-owned-group! [^Process process leader signal]
  ;; The original observation is not sufficient after a wait or group scan.
  ;; A dead/replaced wrapper cannot authorize another numeric group signal.
  ;; The helper pins individual targets; group membership is not atomic.
  (require-valid! (= leader (live-group-leader process))
                  :termination-unverified
                  "Sandbox group ownership changed; refusing further signal")
  (signal-group! signal leader))

(defn- stop-child!
  "Terminate a test child directly, or a production process group; refuse
  to claim complete teardown unless no live group members remain."
  [^Process process admitted?]
  (when process
    (if-not admitted?
      (do (when (.isAlive process) (.destroyForcibly process))
          (require-valid! (.waitFor process 5 TimeUnit/SECONDS)
                          :termination-unverified "Test JVM child has not terminated"))
      (let [pgid (.pid process)]
        ;; If a previous attempt lost the wrapper, a numeric group alone
        ;; cannot authorize further signals. Do not enter the signalling
        ;; path at all in this case, even if the group currently looks empty.
        (if-not (.isAlive process)
          (require-valid! (empty? (group-members! pgid))
                          :termination-unverified
                          "Sandbox wrapper exited with unverified live group; refusing signal")
          (let [leader
                (try
                  (verify-group-leader! process)
                  (catch Throwable t
                    ;; Unknown PGID: never send a negative-PID group signal. Try
                    ;; best-effort direct/descendant teardown, but retain refusal.
                    (doseq [^java.lang.ProcessHandle child (iterator-seq
                                                  (.iterator (.descendants (.toHandle process))))]
                      (.destroyForcibly child))
                    (.destroyForcibly process)
                    (.waitFor process 2 TimeUnit/SECONDS)
                    (throw t)))]
            (when (seq (group-members! pgid))
              (signal-owned-group! process leader "TERM"))
            (.waitFor process 1 TimeUnit/SECONDS)
            (when (seq (group-members! pgid))
              (signal-owned-group! process leader "KILL"))
            (.waitFor process 2 TimeUnit/SECONDS)
            (loop [tries 0]
              (let [live (group-members! pgid)]
                (when (seq live)
                  (require-valid! (< tries 20) :termination-unverified
                                  "Production JVM descendants remain alive")
                  (Thread/sleep 100)
                  (recur (inc tries)))))
            (require-valid! (not (.isAlive process)) :termination-unverified
                            "Sandbox group wrapper has not terminated")))))))

(defn terminate-owned-subprocess!
  "Verify and terminate a directly owned setsid subprocess group using
  the same Linux group-ownership checks as admitted JVM teardown.
  Never call with a process not launched and owned by this worker."
  [^Process process]
  (require-valid! (some? process) :termination-unverified
                  "Missing owned subprocess")
  (stop-child! process true)
  (let [pid (.pid process)]
    (require-valid! (and (not (.isAlive process))
                         (empty? (group-members! pid)))
                    :termination-unverified "Owned subprocess group remains live")
    {:status :verified :mode :forced :scope :subprocess-group
     :pid pid :process-group pid :exit-code (.exitValue process)}))

(defn- attest-jvm-pid! [session namespace-pid]
  (let [pgid (:process-group session)
        members (group-members! pgid)
        matches (filterv
                 (fn [{:keys [pid ns-pids]}]
                   (and (> (count ns-pids) 1)
                        (= namespace-pid (peek ns-pids))
                        (every? (fn [name]
                                  (not= (host-ns name)
                                        (str (Files/readSymbolicLink
                                              (Path/of (str "/proc/" pid "/ns/" name)
                                                       (make-array String 0))))))
                                namespace-names))) members)]
    (require-valid! (= 1 (count matches)) :pid
                    "Cannot uniquely attest JVM PID inside isolated namespaces")
    (:pid (first matches))))

(def ^:private dump-signal-script
  ;; Open a pidfd BEFORE checking identity so PID reuse cannot redirect the
  ;; signal between validation and delivery. Never signal a process group.
  (str "import os, signal, sys\n"
       "pid, ticks, pgid = int(sys.argv[1]), sys.argv[2], int(sys.argv[3])\n"
       "fd = os.pidfd_open(pid)\n"
       "try:\n"
       "    with open('/proc/%d/stat' % pid) as f:\n"
       "        fields = f.read().rsplit(')', 1)[1].split()\n"
       "    if fields[19] != ticks or int(fields[2]) != pgid:\n"
       "        raise RuntimeError('JVM process identity changed')\n"
       "    signal.pidfd_send_signal(fd, signal.SIGQUIT)\n"
       "finally:\n"
       "    os.close(fd)\n"))

(defn- dump-target [pid]
  ;; Diagnostics are optional, including on hosts without readable procfs.
  (try
    (when-let [{:keys [pgid start-ticks]} (proc-details pid)]
      {:pid pid :pgid pgid :start-ticks start-ticks})
    (catch Exception _ nil)))

(defn- request-timeout-thread-dump! [session job-id]
  (let [{:keys [pid pgid start-ticks]} (:dump-target session)]
    (if-not (and pid pgid start-ticks
                 (.isAlive ^Process (:process session)))
      (println "SHARD JVM THREAD DUMP UNAVAILABLE" job-id "no live attested target")
      (let [builder (ProcessBuilder. ^java.util.List
                                    ["python3" "-c" dump-signal-script
                                     (str pid) start-ticks (str pgid)])]
        (.redirectErrorStream builder true)
        (.redirectOutput builder ProcessBuilder$Redirect/INHERIT)
        (let [helper (.start builder)]
          (try
            (if (and (.waitFor helper 2 TimeUnit/SECONDS)
                     (zero? (.exitValue helper)))
              (do
                (println "SHARD JVM THREAD DUMP REQUESTED" job-id "pid" pid
                         "see session stdout/stderr")
                (flush)
                ;; HotSpot emits the dump asynchronously; allow bounded time
                ;; to write it. A delivered signal is not proof of a full dump.
                (Thread/sleep 2000))
              (println "SHARD JVM THREAD DUMP UNAVAILABLE" job-id "signal helper failed"))
            (finally
              (when (.isAlive helper)
                (.destroyForcibly helper)
                (.waitFor helper 1 TimeUnit/SECONDS)))))))))

(defn- release-transport! [session]
  (close-quietly! (:channel session))
  (close-quietly! (:listener session)))

(defn request-cancellation!
  "Nonblocking cancellation intent; deliberately does not take the command
  lock. The command wait observes this flag and performs normal teardown."
  [session]
  (when-let [flag (:cancelled? session)]
    (reset! flag true))
  nil)

(defn- cancelled? [session]
  (when-let [flag (:cancelled? session)] @flag))

(defn- cleanup-socket! [session]
  (when-let [^Path dir (:socket-dir session)]
    (Files/deleteIfExists (.resolve dir "control.sock"))
    (Files/deleteIfExists dir)))

(def ^:private failed-startups (atom {}))

(declare terminate-pinned-subprocess!)

(defn- cleanup-startup! [{:keys [process admitted? pid-namespace-watch
                                process-retirement] :as startup}]
  (release-transport! startup)
  (let [^SocketChannel channel (:channel startup)
        ^ServerSocketChannel listener (:listener startup)]
    (require-valid! (and (or (nil? channel) (not (.isOpen channel)))
                         (or (nil? listener) (not (.isOpen listener))))
                    :termination-unverified "Failed startup control transport remains open"))
  (when-not @process-retirement
    (cond
      (nil? process) (reset! process-retirement :not-launched)
      pid-namespace-watch
      (do (terminate-pinned-subprocess! process pid-namespace-watch)
          (reset! process-retirement :namespace-retired))
      :else
      (do (stop-child! process admitted?)
          (reset! process-retirement (if admitted? :group-only :test-child-retired)))))
  ;; Even successful group cleanup cannot establish retirement of an
  ;; admitted launch for which namespace custody was never acquired.
  (require-valid! (not= :group-only @process-retirement) :termination-unverified
                  "Failed JVM startup has no pinned namespace; workspace retained")
  (cleanup-socket! startup)
  (require-valid! (not (Files/exists ^Path (:socket-dir startup) no-follow))
                  :termination-unverified "Failed startup control directory remains"))

(defn retry-failed-startups!
  "Retry host-local startup cleanup without replacing or cancelling its pin.
   An unresolved launch prevents another startup in this worker process.
   The error-path arity always rethrows, preserving the original failure."
  ([]
   (locking failed-startups
     (doseq [[id startup] @failed-startups]
       (cleanup-startup! startup)
       (swap! failed-startups dissoc id))))
  ([original]
   (try
     (retry-failed-startups!)
     (catch Throwable cleanup
       (when-not (identical? cleanup original)
         (.addSuppressed cleanup original))
       (throw cleanup)))
   (throw original)))

(defn- cleanup-failed-start! [startup original]
  (locking failed-startups
    (let [id (get-in startup [:identity :session-id])
          owned (assoc startup :process-retirement (atom nil))]
      (swap! failed-startups assoc id owned)
      (try
        (cleanup-startup! owned)
        (swap! failed-startups dissoc id)
        (catch Throwable cleanup
          (when-not (identical? cleanup original)
            (.addSuppressed cleanup original))
          (throw cleanup))))))

(defn termination-evidence
  "Return a host-local verified termination record, or nil. Poisoning alone
  is not evidence of termination. Only admitted records can support future
  production replacement; test-only records attest only the direct child."
  [session]
  (when-let [state (:termination session)]
    (let [record @state]
      (when (= :verified (:status record)) record))))

(defn terminate-pinned-subprocess!
  "Terminate the admitted namespace init through its retained watcher.
   Require outer wrapper and group retirement too; never signal a reused
   numeric group if this fails. Preserve the existing abort proof shape."
  [^Process process watcher]
  (pid-namespace/force-terminate! watcher)
  (require-valid! (.waitFor process 3 TimeUnit/SECONDS) :termination-unverified
                  "Subprocess wrapper did not retire after namespace termination")
  (let [pid (.pid process)]
    (require-valid! (empty? (group-members! pid)) :termination-unverified
                    "Subprocess host group remains live after namespace termination")
    {:status :verified :mode :forced :scope :subprocess-group
     :pid pid :process-group pid :exit-code (.exitValue process)}))

(defn pin-subprocess-namespace!
  "Find the blocked payload gate in the owned process group and pin its
   namespace init before allowing the original command to execute."
  [^Process process token]
  (let [leader (verify-group-leader! process)]
    (loop [attempt 0]
      (require-valid! (= leader (live-group-leader process)) :pid
                      "Subprocess wrapper identity changed before gate admission")
      (let [matches (filterv #(pid-namespace/gate-member? % token)
                             (group-members! (:pgid leader)))]
        (cond
          (= 1 (count matches))
          (let [{:keys [pid pgid start-ticks ns-pids]} (first matches)]
            (pid-namespace/watch! {:pid pid :pgid pgid :start-ticks start-ticks
                                   :namespace-pid (peek ns-pids)}))
          (or (> (count matches) 1) (>= attempt 300))
          (refuse! :pid "Cannot uniquely identify subprocess namespace gate")
          :else (do (Thread/sleep 10) (recur (inc attempt))))))))

(defn- verify-pinned-jvm! [session namespace-pid watcher]
  (let [host-pid @(:attested-host-pid session)
        details (when host-pid (proc-details host-pid))]
    (require-valid! (and watcher (:init-pid watcher) (:cancelled? watcher)
                         (not @(:cancelled? watcher))
                         (.isAlive ^Process (:process watcher))
                         details (= (:process-group session) (:pgid details))
                         (= namespace-pid (peek (:ns-pids details)))
                         (> (count (:ns-pids details)) 1)
                         (= (:namespace watcher)
                            (str (Files/readSymbolicLink
                                  (.resolve ^Path (:base details) "ns/pid")))))
                    :pid "Attested JVM is not in the originally pinned PID namespace")))

(defn- verify-process-termination! [session]
  (let [^Process process (:process session)]
    (require-valid! (some? process) :termination-unverified
                    "No launched process to verify")
    (require-valid! (not (.isAlive process)) :termination-unverified
                    "JVM process wrapper is still alive")
    (when (:admitted? session)
      (require-valid! (= (.pid process) (:process-group session))
                      :termination-unverified "Process group identity changed")
      (require-valid! (empty? (group-members! (:process-group session)))
                      :termination-unverified "Production JVM group still contains live members")
      (pid-namespace/verify-terminated! (:pid-namespace-watch session)))
    {:pid (.pid process)
     :exit-code (.exitValue process)
     :process-group (:process-group session)
     :scope (if (:admitted? session) :admitted-process-group :test-child)}))

(defn- finish-termination! [session mode]
  ;; Caller holds the session lock. Publish final evidence only after all
  ;; checks succeed. Retain separate process evidence across socket-cleanup
  ;; failures: never signal an already verified extinct numeric group again.
  (or (termination-evidence session)
      (try
        (release-transport! session)
        (when-not @(:process-termination session)
          (when (= :forced mode)
            (if (:admitted? session)
              (terminate-pinned-subprocess! (:process session) (:pid-namespace-watch session))
              (stop-child! (:process session) false)))
          (reset! (:process-termination session)
                  (verify-process-termination! session)))
        ;; Babashka's SCI exposes these concrete socket channel classes,
        ;; not the generic java.nio.channels.Channel interface.
        (let [^SocketChannel channel (:channel session)
              ^ServerSocketChannel listener (:listener session)]
          (require-valid! (and (some? channel) (not (.isOpen channel))
                               (some? listener) (not (.isOpen listener)))
                          :termination-unverified "JVM control transport remains open"))
        (cleanup-socket! session)
        (require-valid! (not (Files/exists ^Path (:socket-dir session) no-follow))
                        :termination-unverified "JVM control socket directory remains")
        (let [record (merge @(:process-termination session)
                            (:identity session)
                            {:status :verified :mode mode
                             :verified-at (str (java.time.Instant/now))})]
          (reset! (:termination session) record)
          record)
        (catch Throwable t
          (reset! (:termination session)
                  {:status :unverified :mode mode :message (.getMessage t)})
          (throw t)))))

(defn- poison!
  "Invalidate before teardown; never reuse a poisoned session."
  [session]
  (reset! (:phase session) :poisoned)
  (finish-termination! session :forced))

(defn- poison-after-failure! [session original]
  (try
    (poison! session)
    (catch Throwable teardown-error
      ;; Preserve both errors, but keep the teardown refusal primary.
      (when-not (identical? teardown-error original)
        (.addSuppressed teardown-error original))
      (throw teardown-error))))

(defn- accept-before! [^ServerSocketChannel listener ^Process process timeout-ms]
  (.configureBlocking listener false)
  (let [deadline (+ (System/nanoTime) (* 1000000 timeout-ms))]
    (loop []
      (if-let [channel (.accept listener)]
        channel
        (cond
          (not (.isAlive process))
          (refuse! :child-exited "JVM exited before connecting" {:exit (.exitValue process)})
          (<= deadline (System/nanoTime))
          (refuse! :startup-timeout "JVM did not connect before deadline")
          :else (do (Thread/sleep 15) (recur)))))))

(defn- bounded-exchange!
  "Execute blocking socket I/O with a deadline on a daemon control thread.

  A daemon (rather than Clojure's global future executor) ensures that a
  completed host JVM can exit without waiting for unused executor threads.
  The caller MUST close the socket and poison the child on timeout."
  ([session request timeout-ms]
   (bounded-exchange! session request timeout-ms nil))
  ([session request timeout-ms observe!]
   (bounded-exchange! session request timeout-ms observe! nil))
  ([session request timeout-ms observe! decide!]
  (let [^OutputStream out (:output session)
        ^InputStream in (:input session)
        result (promise)
        thread (Thread.
                (fn []
                  (let [answer (try
                                 {:reply (do
                                           (protocol/write-frame! out request :host-to-worker)
                                           (protocol/read-frame! in :worker-to-host))}
                                 (catch Throwable t {:failure t}))]
                    (deliver result (assoc answer :completed-ns (System/nanoTime)))))
                (str "shard-jvm-control-" (:worker-id (:identity session))))]
    (.setDaemon thread true)
    (let [started (System/nanoTime)
          budget (* 1000000 timeout-ms)
          _ (.start thread)
          deadline (+ started budget)
          answer (loop []
                   (when (cancelled? session)
                     (refuse! :cancelled "JVM control command cancelled"
                              {:type (:type request) :seq (:seq request)}))
                   (let [remaining (- deadline (System/nanoTime))
                         wait-ms (long (max 0 (min 100 (quot (+ remaining 999999) 1000000))))
                         reply (deref result wait-ms timeout-value)]
                     (if decide!
                       (do
                         (when (and observe! (= timeout-value reply) (not (cancelled? session)))
                           (let [elapsed (- (System/nanoTime) started)]
                             (when (and (< elapsed budget) (not (realized? result)))
                               (observe! (quot elapsed 1000000)))))
                         (case (:outcome
                                (decide!
                                 (fn []
                                   (let [available (deref result 0 timeout-value)]
                                     {:elapsed-ns (- (System/nanoTime) started)
                                      :completion-ns (when (not= timeout-value available)
                                                       (- (:completed-ns available) started))
                                      :interrupted? (cancelled? session)}))))
                           :completed @result
                           :timed-out timeout-value
                           :abort-accepted (refuse! :job-aborted "JVM job aborted by operator"
                                                    {:type (:type request) :seq (:seq request)})
                           :interrupted (refuse! :cancelled "JVM control command cancelled"
                                                 {:type (:type request) :seq (:seq request)})
                           :pending (recur)))
                       (if (and (= timeout-value reply) (pos? remaining)
                              (< (System/nanoTime) deadline))
                       (do
                         (when (and observe! (not (cancelled? session)))
                           (let [elapsed (- (System/nanoTime) started)]
                             (when (and (< elapsed budget) (not (realized? result)))
                               (observe! (quot elapsed 1000000)))))
                         (recur))
                       reply))))]
      (when (cancelled? session)
        (refuse! :cancelled "JVM control command cancelled"
                 {:type (:type request) :seq (:seq request)}))
      (when (or (= timeout-value answer)
                (>= (- (:completed-ns answer) started) budget))
        (refuse! :response-timeout "Timed out awaiting JVM control reply"
                 {:type (:type request) :seq (:seq request)}))
      (when-let [failure (:failure answer)]
        (throw failure))
      (when-not (:reply answer)
        (refuse! :unexpected-eof "JVM control socket closed before reply"
                 {:type (:type request) :seq (:seq request)}))
      (:reply answer)))))

(defn- verify-reply!
  [session request reply expected-type]
  (doseq [field [:session-id :worker-id :runtime-fingerprint]]
    (when-not (= (get (:identity session) field) (get reply field))
      (refuse! :identity "JVM reply has wrong identity"
               {:field field :seq (:seq request)})))
  (require-valid! (= (:seq request) (:seq reply)) :sequence
                  "JVM reply has wrong command sequence")
  (if (:admitted? session)
    (if (= :ready (:type reply))
      (let [host-pid (attest-jvm-pid! session (:pid reply))]
        (reset! (:attested-host-pid session) host-pid))
      (do
        (require-valid! (= (:namespace-pid session) (:pid reply)) :pid
                        "Reply JVM PID changed within isolated namespace")
        (when-not (= :stopped (:type reply))
          (require-valid! (= @(:attested-host-pid session)
                             (attest-jvm-pid! session (:pid reply))) :pid
                          "Host JVM process identity changed"))))
    (require-valid! (= (.pid ^Process (:process session)) (:pid reply)) :pid
                    "JVM reply PID is not the launched process"))
  (require-valid! (expected-type (:type reply)) :unexpected-response
                  "Unexpected JVM reply type")
  reply)

(defn- complete-result!
  [session request reply]
  (verify-reply! session request reply #{:result :error})
  (require-valid! (= (:job-id request) (:job-id reply)) :job
                  "JVM replied for a different or unknown claimed job")
  (when (= :result (:type reply))
    (require-valid! (= (:namespace request) (:namespace reply)) :namespace
                    "JVM result was attributed to a different namespace"))
  reply)

(def ^:private unix-socket-path-max-bytes
  ;; Linux sockaddr_un.sun_path is 108 bytes including the NUL terminator.
  ;; Reject addresses longer than 107 UTF-8 bytes before attempting bind.
  107)

(defn- socket-address!
  "Choose a socket pathname visible to BOTH the host and the child JVM.

  The absolute clone path may be arbitrarily deep and is often longer than
  sockaddr_un permits. A pathname relative to the clone is safe ONLY when
  the host process's real cwd is that clone: ProcessBuilder and Bubblewrap
  both launch the JVM with that same cwd. Never use a symlink alias or place
  the control socket in host /tmp (the sandbox has private /tmp)."
  [^Path socket ^Path cwd]
  (let [absolute (str socket)
        byte-length (fn [s] (alength (.getBytes ^String s StandardCharsets/UTF_8)))]
    (cond
      (<= (byte-length absolute) unix-socket-path-max-bytes)
      absolute

      ;; The worker process is launched from its owned clone. Verify rather
      ;; than assume that property; tests sometimes launch from elsewhere.
      (and (.startsWith socket cwd)
           (Files/isSameFile cwd (Path/of "." (make-array String 0)))
           (<= (byte-length (str (.relativize cwd socket)))
               unix-socket-path-max-bytes))
      (str (.relativize cwd socket))

      :else
      (refuse! :socket-path-too-long
               "Unix control socket pathname exceeds Linux's 107-byte limit"
               {:absolute-path absolute
                :absolute-bytes (byte-length absolute)
                :relative-bytes (when (.startsWith socket cwd)
                                  (byte-length (str (.relativize cwd socket))))}))))

(defn start!
  "Start one persistent JVM with an explicit trust boundary.

  TEST: :test-only? true uses a direct JVM, never a production claim token.
  PRODUCTION: :admission must contain owned :workspace, :run-dir,
  :control-dir, :worker-env and permitted sandbox binaries. A genuine probe
  MUST succeed before launching the sandboxed JVM. :cwd/:control-dir must
  match the owned clone configuration. No unsandboxed fallback exists.

  The caller must stop!/abort! every returned session and retain workspaces
  when termination evidence is missing. This function does not claim jobs."
  [{:keys [test-only? admission command cwd control-dir stdout-file stderr-file
           worker-id runtime-fingerprint startup-timeout-ms shutdown-timeout-ms custody-context]}]
  ;; Worker admission and retry are serialized by the owner. A retained
  ;; failed launch must not be replaced by another session.
  (require-valid! (empty? @failed-startups) :termination-unverified
                  "Unresolved JVM startup cleanup; refusing new session")
  (require-valid! (not= (true? test-only?) (some? admission)) :not-admitted
                  "Choose exactly one of explicit test-only or native admission")
  (require-valid! (and (vector? command) (seq command)
                       (every? #(and (string? %) (not (empty? %))) command))
                  :configuration "JVM command must be a nonempty vector of strings")
  (let [startup-ms (pos-ms! (or startup-timeout-ms default-startup-ms) :startup-timeout-ms)
        shutdown-ms (pos-ms! (or shutdown-timeout-ms default-shutdown-ms) :shutdown-timeout-ms)
        cwd (path! cwd :cwd)
        control-dir (path! control-dir :control-dir)
        stdout (path! stdout-file :stdout-file)
        stderr (path! stderr-file :stderr-file)
        identity {:session-id (protocol/new-session-id)
                  :worker-id worker-id :runtime-fingerprint runtime-fingerprint}
        _ (protocol/validate-message!
           (merge {:version protocol/protocol-version :type :hello :seq 0} identity)
           :host-to-worker)
        admitted? (some? admission)
        _ (when admitted?
            (require-valid! (map? admission) :configuration
                            "Production admission options must be a map")
            (require-valid! (= (path! (:workspace admission) :workspace) cwd)
                            :configuration "Session cwd must equal admitted workspace")
            (require-valid! (= (path! (:control-dir admission) :control-dir)
                               control-dir)
                            :configuration "Session control dir must be admitted"))]
    (require-valid! (Files/isDirectory cwd (make-array java.nio.file.LinkOption 0))
                    :configuration "Working directory does not exist")
    (require-valid! (Files/isDirectory control-dir (make-array java.nio.file.LinkOption 0))
                    :configuration "Control parent directory does not exist")
    (require-valid! (and (not= stdout stderr)
                         (Files/isDirectory (.getParent stdout) (make-array java.nio.file.LinkOption 0))
                         (Files/isDirectory (.getParent stderr) (make-array java.nio.file.LinkOption 0)))
                    :configuration "Independent log parent directories must exist")
    ;; A successful probe alone is not admission of the later JVM. The exact
    ;; launch plan and live process/PID must also be attested before :active.
    ;; This runs BEFORE socket creation or process startup.
    (let [launch (when admitted?
                   (let [options (assoc admission :command
                                        (pid-namespace/gate-command (:session-id identity) command))
                         checked-before (admission/plan! options)
                         _ (admission/probe! options)
                         checked-after (admission/plan! options)]
                     (require-valid! (= checked-before checked-after)
                                     :admission-changed
                                     "Sandbox plan changed between probe and launch")
                     checked-after))
          socket-dir (Files/createTempDirectory control-dir "s-"
                                               (make-array java.nio.file.attribute.FileAttribute 0))
          listener (atom nil)
          process (atom nil)
          channel (atom nil)
          namespace-watch (atom nil)
          session-base {:identity identity :socket-dir socket-dir
                        :admitted? admitted?
                        :startup-timeout-ms startup-ms :shutdown-timeout-ms shutdown-ms}]
      (try
        (let [socket (.resolve socket-dir "control.sock")
              socket-address (socket-address! socket cwd)
              server (ServerSocketChannel/open StandardProtocolFamily/UNIX)]
          (reset! listener server)
          (.bind server (UnixDomainSocketAddress/of socket-address))
          (let [builder (ProcessBuilder. ^java.util.List
                                         (if admitted? (:argv launch) command))
                env (.environment builder)]
            (.directory builder (.toFile cwd))
            (when admitted? (.putAll env (:env launch)))
            (.redirectOutput builder (.toFile stdout))
            (.redirectError builder (.toFile stderr))
            (.put env "SHARD_CONTROL_SOCKET" socket-address)
            (.put env "SHARD_SESSION_ID" (:session-id identity))
            (.put env "SHARD_WORKER_ID" worker-id)
            (.put env "SHARD_RUNTIME_FINGERPRINT" runtime-fingerprint)
            (reset! process (.start builder)))
          ;; The JVM must not execute until its sandbox init is pinned.
          (when admitted?
            (reset! namespace-watch (pin-subprocess-namespace! @process (:session-id identity)))
            (binding [namespace-custody/*execution* (assoc custody-context :session identity)]
              (pid-namespace/release! @process @namespace-watch)))
          (reset! channel (accept-before! server @process startup-ms))
          (let [session (assoc session-base
                               :listener server :process @process :channel @channel
                               :input (Channels/newInputStream ^SocketChannel @channel)
                               :output (Channels/newOutputStream ^SocketChannel @channel)
                               :phase (atom :starting)
                               :cancelled? (atom false)
                               :termination (atom {:status :pending})
                               :process-termination (atom nil)
                               :process-group (when admitted? (.pid ^Process @process))
                               :attested-host-pid (atom nil)
                               :next-seq (atom 1)
                               :completed-job-ids (atom #{}))
                request (merge {:version protocol/protocol-version
                                :type :hello :seq 0} identity)
                ready (bounded-exchange! session request startup-ms)]
            (verify-reply! session request ready #{:ready})
            ;; The handshake must attest the SAME namespace, never replace
            ;; the pre-execution pin with a later observation.
            (when admitted?
              (verify-pinned-jvm! session (:pid ready) @namespace-watch))
            (reset! (:phase session) :active)
            (assoc session :pid-namespace-watch @namespace-watch
                           :pid (:pid ready)
                           :namespace-pid (:pid ready)
                           :host-jvm-pid @(:attested-host-pid session)
                           :dump-target (dump-target
                                         (if admitted?
                                           @(:attested-host-pid session)
                                           (.pid ^Process @process))))))
        (catch Throwable t
          (cleanup-failed-start!
            (assoc session-base :listener @listener :channel @channel
                                :process @process :pid-namespace-watch @namespace-watch)
            t)
          (throw t))))))

(defn run!
  "Run ONE namespace using this same JVM; claim ownership remains with Shard.

  Returns protocol :result or :error exactly as received and validated.
  Ordinary assertion failure is :result with :failed status and does not
  poison a healthy session. An execution error is NOT silently a pass.
  A lost/malformed/late response poisons the session and is thrown."
  ([session job-id namespace timeout-ms]
   (run! session job-id namespace timeout-ms nil))
  ([session job-id namespace timeout-ms observe!]
   (run! session job-id namespace timeout-ms observe! nil))
  ([session job-id namespace timeout-ms observe! decide!]
  (locking session
    (require-valid! (= :active @(:phase session)) :session-not-active
                    "Cannot dispatch to a closed or poisoned JVM session")
    (let [seq-number @(:next-seq session)
          request (merge {:version protocol/protocol-version
                          :type :run :seq seq-number
                          :job-id job-id :namespace namespace :timeout-ms timeout-ms}
                         (:identity session))]
      (protocol/validate-message! request :host-to-worker)
      (require-valid! (not (contains? @(:completed-job-ids session) job-id))
                      :duplicate-job "Job already addressed to this JVM")
      (try
        (when (:admitted? session)
          (namespace-custody/record-persistent-dispatch! session request))
        (let [reply (->> (bounded-exchange! session request (long timeout-ms) observe! decide!)
                         (complete-result! session request))]
          (swap! (:completed-job-ids session) conj job-id)
          (swap! (:next-seq session) inc)
          reply)
        (catch Throwable t
          (try
            (when (and (not (cancelled? session))
                       (#{:response-timeout :job-aborted}
                         (:shard.runtime.jvm-session/reason (ex-data t)))
                       (= :run (:type (ex-data t))))
              (reset! (:phase session) :poisoned)
              (try
                (request-timeout-thread-dump! session job-id)
                (catch Throwable diagnostic-error
                  (binding [*out* *err*]
                    (println "SHARD JVM THREAD DUMP UNAVAILABLE" job-id
                             (.getMessage diagnostic-error))))))
            (finally
              ;; Even a failed or interrupted diagnostic MUST reach teardown.
              (poison-after-failure! session t)))
          (throw t)))))))

(defn stop!
  "Request an orderly JVM shutdown and verify its exit status.

  An unresponsive JVM poisons the session; production teardown verifies that
  its process group has no remaining live members."
  [session]
  (locking session
    (require-valid! (= :active @(:phase session)) :session-not-active
                    "Cannot stop an inactive JVM session")
    (let [request (merge {:version protocol/protocol-version
                          :type :shutdown :seq @(:next-seq session)}
                         (:identity session))]
      (try
        (let [reply (bounded-exchange! session request (:shutdown-timeout-ms session))]
          (verify-reply! session request reply #{:stopped})
          (require-valid! (.waitFor ^Process (:process session)
                                    (:shutdown-timeout-ms session) TimeUnit/MILLISECONDS)
                          :shutdown-timeout "JVM failed to terminate after shutdown")
          (require-valid! (zero? (.exitValue ^Process (:process session)))
                          :nonzero-exit "JVM exited nonzero after shutdown")
          (finish-termination! session :orderly)
          (reset! (:phase session) :stopped)
          {:status :stopped :pid (:pid session) :jobs (count @(:completed-job-ids session))})
        (catch Throwable t
          (poison-after-failure! session t)
          (throw t))))))

(defn abort!
  "Force a poisoned session to stop; production mode verifies group cleanup."
  [session]
  (request-cancellation! session)
  (locking session
    (when-not (= :stopped @(:phase session))
      (poison! session))
    nil))
