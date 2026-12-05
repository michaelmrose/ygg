(ns shard.pid-namespace-test
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [shard.runtime.pid-namespace :as custody]
            [shard.runtime.jvm-session])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent TimeUnit]))

(def ^:private fixture-script
  (str "import os, pathlib, sys, time\n"
       "root = pathlib.Path(sys.argv[1])\n"
       "def write(name):\n"
       "    row = pathlib.Path('/proc/self/stat').read_text(); pid = int(row.split(' ',1)[0]); fields = row.rsplit(')',1)[1].split()\n"
       "    (root / (name+'.tmp')).write_text('{:pid %d :pgid %s :start-ticks %s :namespace-pid %d}' % (pid, fields[2], fields[19], os.getpid()))\n"
       "    (root / (name+'.tmp')).rename(root / name)\n"
       "if os.fork() == 0:\n"
       "    write('target'); time.sleep(20); os._exit(0)\n"
       "if os.fork() == 0:\n"
       "    os.setsid(); write('escaped'); time.sleep(20); os._exit(0)\n"
       "write('init')\n"
       "for i in range(2000):\n"
       "    if (root / 'stop').exists(): break\n"
       "    time.sleep(.01)\n"))

(defn- read-ready [root name]
  (let [f (io/file root name)]
    (loop [n 0]
      (cond (.isFile f) (edn/read-string (slurp f))
            (= n 300) (throw (ex-info "Namespace fixture did not start" {:file name}))
            :else (do (Thread/sleep 10) (recur (inc n)))))))

(defn- live? [pid]
  (let [p (.toPath (io/file "/proc" (str pid) "stat"))]
    (try
      (let [s (Files/readString p) state (nth s (+ 2 (.lastIndexOf s ")")))]
        (not (#{\Z \X} state)))
      (catch java.nio.file.NoSuchFileException _ false))))

(deftest pinned-namespace-init-covers-other-process-groups
  (let [root (.toFile (Files/createTempDirectory "shard-pidns-" (make-array FileAttribute 0)))
        p (.start (ProcessBuilder. ["setsid" "unshare" "-Urpf" "python3" "-c" fixture-script (str root)]))
        watcher (atom nil)
        verify! (ns-resolve 'shard.runtime.jvm-session 'verify-process-termination!)]
    (try
      (let [target (read-ready root "target") escaped (read-ready root "escaped") init (read-ready root "init")
            session {:process p :process-group (.pid p) :admitted? true
                     :attested-host-pid (atom (:pid target))}]
        (is (= 1 (:namespace-pid init)))
        (is (not= (:pgid target) (:pgid escaped)))
        (is (live? (:pid escaped)))
        (is (thrown? clojure.lang.ExceptionInfo (custody/watch! (update target :start-ticks inc))))
        (reset! watcher (custody/watch! target))
        (is (= (:pid init) (:init-pid @watcher)))
        (is (= (str (:start-ticks init)) (:init-start-ticks @watcher)))
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-terminated! @watcher)))
        (is (live? (:pid escaped)))
        (let [cancelled (custody/watch! target)]
          (custody/cancel! cancelled)
          (is (thrown? clojure.lang.ExceptionInfo (custody/verify-terminated! cancelled))))
        (spit (io/file root "stop") "stop")
        (is (.waitFor p 5 TimeUnit/SECONDS))
        (is (= (:pid init) (:init-pid (custody/verify-terminated! @watcher))))
        (is (not (live? (:pid escaped))))
        (is (not (live? (:pid target))))
        (is (thrown? clojure.lang.ExceptionInfo (verify! session)))
        (is (= :admitted-process-group (:scope (verify! (assoc session :pid-namespace-watch @watcher)))))
        (is (= :test-child (:scope (verify! (assoc session :admitted? false)))))
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-terminated! nil))))
      (finally
        (when @watcher (custody/cancel! @watcher))
        (spit (io/file root "stop") "stop")
        (when-not (.waitFor p 5 TimeUnit/SECONDS) (.destroyForcibly p))
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest admitted-jvm-forced-retirement-uses-original-namespace-pin
  (let [root (.toFile (Files/createTempDirectory "shard-jvm-retirement-" (make-array FileAttribute 0)))
        p (.start (ProcessBuilder. ["setsid" "unshare" "-Urpf" "python3" "-c" fixture-script (str root)]))
        watcher (atom nil)
        channel (java.nio.channels.SocketChannel/open)
        listener (java.nio.channels.ServerSocketChannel/open)
        control (Files/createDirectory (.toPath (io/file root "control")) (make-array FileAttribute 0))
        poison! (ns-resolve 'shard.runtime.jvm-session 'poison!)
        evidence (ns-resolve 'shard.runtime.jvm-session 'termination-evidence)
        stop-child (ns-resolve 'shard.runtime.jvm-session 'stop-child!)
        cleanup (ns-resolve 'shard.runtime.jvm-session 'cleanup-socket!)
        attempts (atom 0)]
    (try
      (let [target (read-ready root "target") escaped (read-ready root "escaped")
            session {:process p :process-group (.pid p) :admitted? true
                     :attested-host-pid (atom (:pid target))
                     :identity {:session-id "forced-jvm" :worker-id "fixture"}
                     :phase (atom :active) :termination (atom {:status :pending})
                     :process-termination (atom nil)
                     :channel channel :listener listener :socket-dir control}]
        (is (live? (:pid escaped)))
        (reset! watcher (custody/watch! target))
        (let [session (assoc session :pid-namespace-watch @watcher)]
          (with-redefs-fn {stop-child (fn [& _] (throw (ex-info "Legacy teardown forbidden" {})))}
            (fn []
              (is (thrown? clojure.lang.ExceptionInfo (poison! (dissoc session :pid-namespace-watch))))
              (is (nil? (evidence session)))
              (is (nil? @(:process-termination session)))
              (is (.isAlive p))
              (is (live? (:pid escaped)))
              (with-redefs-fn {cleanup (fn [_] (swap! attempts inc) (throw (ex-info "Fixture socket cleanup failure" {})))}
                #(is (thrown? clojure.lang.ExceptionInfo (poison! session))))
              (is (= 1 @attempts))
              (is (= :poisoned @(:phase session)))
              (is (nil? (evidence session)))
              (is (= :admitted-process-group (:scope @(:process-termination session))))
              (is (not (.isAlive p)))
              (is (not (live? (:pid target))))
              (is (not (live? (:pid escaped))))
              (is (not (.isOpen channel)))
              (is (not (.isOpen listener)))
              (let [force (ns-resolve 'shard.runtime.pid-namespace 'force-terminate!)]
                (with-redefs-fn {force (fn [_] (throw (ex-info "Must not repeat verified teardown" {})))}
                  (fn []
                    (let [proof (poison! session)]
                      (is (= :verified (:status proof)))
                      (is (= :admitted-process-group (:scope proof)))
                      (is (= :forced (:mode proof)))
                      (is (= "forced-jvm" (:session-id proof)))
                      (is (= proof (evidence session) (poison! session)))
                      (is (not (Files/exists control (make-array java.nio.file.LinkOption 0))))))))))))
      (finally
        (when @watcher (custody/cancel! @watcher))
        (.close channel) (.close listener)
        (spit (io/file root "stop") "stop")
        (when-not (.waitFor p 5 TimeUnit/SECONDS) (.destroyForcibly p))
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest failed-startup-retains-original-pin-across-cleanup-retries
  (let [root (.toFile (Files/createTempDirectory "shard-startup-cleanup-" (make-array FileAttribute 0)))
        p (.start (ProcessBuilder. ["setsid" "unshare" "-Urpf" "python3" "-c" fixture-script (str root)]))
        watcher (atom nil)
        channel (java.nio.channels.SocketChannel/open)
        listener (java.nio.channels.ServerSocketChannel/open)
        control (Files/createDirectory (.toPath (io/file root "control")) (make-array FileAttribute 0))
        obstacle (.toFile (.resolve control "obstacle"))
        runtime 'shard.runtime.jvm-session
        failed-start! (ns-resolve runtime 'cleanup-failed-start!)
        retry! (ns-resolve runtime 'retry-failed-startups!)
        registry-var (ns-resolve runtime 'failed-startups)
        force-var (ns-resolve runtime 'terminate-pinned-subprocess!)
        legacy-var (ns-resolve runtime 'stop-child!)
        retained (atom {})
        original (ex-info "Original handshake refusal" {})
        failure (ex-info "Injected retirement refusal" {})]
    (try
      (let [target (read-ready root "target") escaped (read-ready root "escaped")
            base {:process p :process-group (.pid p) :admitted? true
                  :attested-host-pid (atom (:pid target))
                  :identity {:session-id "failed-start"}
                  :channel channel :listener listener :socket-dir control}]
        (reset! watcher (custody/watch! target))
        (let [startup (assoc base :pid-namespace-watch @watcher)]
          (with-redefs-fn {registry-var retained
                           legacy-var (fn [& _] (throw (ex-info "Legacy teardown forbidden" {})))}
            (fn []
              (let [error (with-redefs-fn {force-var (fn [process pin]
                                                        (is (identical? p process))
                                                        (is (identical? @watcher pin))
                                                        (throw failure))}
                            #(try (failed-start! startup original) nil (catch Throwable t t)))]
                (is (identical? failure error))
                (is (some #(identical? original %) (.getSuppressed ^Throwable error))))
              (is (identical? @watcher (get-in @retained ["failed-start" :pid-namespace-watch])))
              (is (nil? @(get-in @retained ["failed-start" :process-retirement])))
              (is (not @(:cancelled? @watcher)))
              (is (not (.isOpen channel)))
              (is (not (.isOpen listener)))
              (is (live? (:pid escaped)))
              (spit obstacle "block socket cleanup")
              (is (thrown? java.nio.file.DirectoryNotEmptyException (retry!)))
              (is (not (.isAlive p)))
              (is (not (live? (:pid escaped))))
              (is (= :namespace-retired @(get-in @retained ["failed-start" :process-retirement])))
              (is (identical? @watcher (get-in @retained ["failed-start" :pid-namespace-watch])))
              (.delete obstacle)
              (with-redefs-fn {force-var (fn [& _] (throw (ex-info "Must not repeat termination" {})))}
                #(retry!))
              (is (empty? @retained))
              (is (not (Files/exists control (make-array java.nio.file.LinkOption 0))))))))
      (finally
        (when @watcher (custody/cancel! @watcher))
        (.close channel) (.close listener)
        (spit (io/file root "stop") "stop")
        (when-not (.waitFor p 5 TimeUnit/SECONDS) (.destroyForcibly p))
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest unpinned-startup-cannot-promote-group-retirement
  (let [root (.toFile (Files/createTempDirectory "shard-unpinned-startup-" (make-array FileAttribute 0)))
        p (.start (ProcessBuilder. ["setsid" "sleep" "20"]))
        runtime 'shard.runtime.jvm-session
        failed-start! (ns-resolve runtime 'cleanup-failed-start!)
        retry! (ns-resolve runtime 'retry-failed-startups!)
        registry-var (ns-resolve runtime 'failed-startups)
        stop-var (ns-resolve runtime 'stop-child!)
        retained (atom {})
        startup {:process p :admitted? true :identity {:session-id "unpinned"}
                 :socket-dir (.toPath root)}]
    (try
      (with-redefs-fn {registry-var retained}
        (fn []
          (is (thrown? clojure.lang.ExceptionInfo (failed-start! startup (ex-info "Handshake failed" {}))))
          (is (not (.isAlive p)))
          (is (= :group-only @(get-in @retained ["unpinned" :process-retirement])))
          (is (.isDirectory root))
          (with-redefs-fn {stop-var (fn [& _] (throw (ex-info "Repeated group signal" {})))}
            #(let [original (ex-info "Worker failed" {})
                   error (try (retry! original) nil (catch Throwable t t))]
               (is (instance? clojure.lang.ExceptionInfo error))
               (is (re-find #"no pinned namespace" (.getMessage ^Throwable error)))
               (is (some (fn [t] (identical? original t)) (.getSuppressed ^Throwable error)))))
          (is (= #{"unpinned"} (set (keys @retained))))))
      (finally
        (when (.isAlive p) (.destroyForcibly p))
        (.waitFor p 5 TimeUnit/SECONDS)
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest startup-catch-retains-pinned-namespace-and-refuses-replacement
  (let [root (.toFile (Files/createTempDirectory "shard-startup-catch-" (make-array FileAttribute 0)))
        control (.toFile (Files/createDirectory (.toPath (io/file root "control")) (make-array FileAttribute 0)))
        runtime 'shard.runtime.jvm-session
        start! (ns-resolve runtime 'start!)
        retry! (ns-resolve runtime 'retry-failed-startups!)
        registry-var (ns-resolve runtime 'failed-startups)
        force-var (ns-resolve runtime 'terminate-pinned-subprocess!)
        retained (atom {})
        watcher (atom nil)
        process (atom nil)
        release-var (ns-resolve 'shard.runtime.pid-namespace 'release!)
        release @release-var
        released-pin (atom nil)
        verify-pin (ns-resolve runtime 'verify-pinned-jvm!)
        original (ex-info "Injected post-pin startup refusal" {})
        cleanup (ex-info "Injected first cleanup refusal" {})
        prefix ["setsid" "unshare" "-Urpf"]
        options {:command ["python3" "-c" fixture-script (str root)] :cwd root :control-dir control
                 :stdout-file (io/file root "stdout") :stderr-file (io/file root "stderr")
                 :worker-id "startup-fixture" :runtime-fingerprint (apply str (repeat 64 "a"))
                 :admission {:workspace root :control-dir control}}]
    (try
      (with-redefs-fn
        {registry-var retained
         (ns-resolve 'shard.runtime.admission 'plan!) (fn [options] {:argv (into prefix (:command options)) :env {}})
         (ns-resolve 'shard.runtime.admission 'probe!) (constantly true)
         release-var (fn [p pin]
                       (is (not (.exists (io/file root "target"))))
                       (is (.isAlive ^Process (:process pin)))
                       (reset! released-pin pin)
                       (release p pin))
         (ns-resolve runtime 'accept-before!) (fn [_ p _]
                                                (reset! process p)
                                                (java.nio.channels.SocketChannel/open))
         (ns-resolve runtime 'bounded-exchange!) (fn [& _]
                                                   {:pid (:namespace-pid (read-ready root "target"))})
         (ns-resolve runtime 'verify-reply!) (fn [session & _]
                                              (let [target (read-ready root "target")]
                                                (reset! (:attested-host-pid session) (:pid target))
                                                (is (thrown? clojure.lang.ExceptionInfo
                                                             (verify-pin session (:namespace-pid target)
                                                                         (assoc @released-pin :namespace "pid:[0]"))))
                                                (is (thrown? clojure.lang.ExceptionInfo
                                                             (verify-pin session (:namespace-pid target) nil)))))
         (ns-resolve runtime 'dump-target) (fn [& _] (throw original))}
        (fn []
          (let [error (with-redefs-fn {force-var (fn [p pin]
                                                    (is (identical? @process p))
                                                    (is (identical? @released-pin pin))
                                                    (reset! watcher pin)
                                                    (throw cleanup))}
                        #(try (start! options) nil (catch Throwable t t)))]
            (is (identical? cleanup error))
            (is (some #(identical? original %) (.getSuppressed ^Throwable error))))
          (is (= 1 (count @retained)))
          (is (identical? @watcher (:pid-namespace-watch (first (vals @retained)))))
          (is (not @(:cancelled? @watcher)))
          (is (.isAlive ^Process @process))
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unresolved JVM startup cleanup" (start! {})))
          (is (identical? original (try (retry! original) nil (catch Throwable t t))))
          (is (empty? @retained))
          (is (not (.isAlive ^Process @process)))
          (is (empty? (seq (.listFiles control))))))
      (finally
        (when @watcher (custody/cancel! @watcher))
        (spit (io/file root "stop") "stop")
        (when-let [^Process p @process]
          (when-not (.waitFor p 5 TimeUnit/SECONDS) (.destroyForcibly p)))
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest startup-without-isolated-gate-never-executes-jvm
  (let [root (.toFile (Files/createTempDirectory "shard-jvm-gate-refusal-" (make-array FileAttribute 0)))
        control (.toFile (Files/createDirectory (.toPath (io/file root "control")) (make-array FileAttribute 0)))
        marker (io/file root "executed")
        runtime 'shard.runtime.jvm-session
        start! (ns-resolve runtime 'start!)
        retained (atom {})
        options {:command ["touch" (str marker)] :cwd root :control-dir control
                 :stdout-file (io/file root "stdout") :stderr-file (io/file root "stderr")
                 :worker-id "gate-refusal" :runtime-fingerprint (apply str (repeat 64 "a"))
                 :admission {:workspace root :control-dir control}}]
    (try
      (with-redefs-fn
        {(ns-resolve runtime 'failed-startups) retained
         (ns-resolve 'shard.runtime.admission 'plan!) (fn [options] {:argv (into ["setsid"] (:command options)) :env {}})
         (ns-resolve 'shard.runtime.admission 'probe!) (constantly true)
         #'custody/release! (fn [& _] (is false "Unadmitted payload must not be released"))
         (ns-resolve runtime 'accept-before!) (fn [& _] (is false "Unadmitted JVM must not reach handshake"))}
        (fn []
          (is (thrown? clojure.lang.ExceptionInfo (start! options)))
          (is (not (.exists marker)))
          (is (= 1 (count @retained)))
          (let [startup (first (vals @retained))]
            (is (nil? (:pid-namespace-watch startup)))
            (is (= :group-only @(:process-retirement startup)))
            (is (not (.isAlive ^Process (:process startup)))))
          (is (not (.exists marker)))))
      (finally
        (doseq [{:keys [^Process process]} (vals @retained)]
          (when (.isAlive process) (.destroyForcibly process))
          (.waitFor process 5 TimeUnit/SECONDS))
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest abrupt-worker-death-retires-pinned-namespace
  (let [root (.toFile (Files/createTempDirectory "shard-owner-death-" (make-array FileAttribute 0)))
        sandbox (.start (ProcessBuilder. ["setsid" "unshare" "-Urpf" "python3" "-c" fixture-script (str root)]))
        owner (atom nil)]
    (try
      (let [target (read-ready root "target") escaped (read-ready root "escaped")
            init (read-ready root "init")
            marker (io/file root "watcher")
            bb (.getCanonicalPath (io/file "/proc/self/exe"))
            expression (str "(require '[shard.runtime.pid-namespace :as custody]) "
                            "(let [w (custody/watch! " (pr-str target) ")] "
                            "(spit " (pr-str (str marker)) " (pr-str {:pid (.pid (:process w)) :init-pid (:init-pid w)})) "
                            "(Thread/sleep 20000))")]
        (reset! owner (.start (ProcessBuilder. [bb "-cp" (.getCanonicalPath (io/file "src")) "-e" expression])))
        (let [watcher (read-ready root "watcher")]
          (is (= (:pid init) (:init-pid watcher)))
          (is (live? (:pid watcher)))
          (is (live? (:pid escaped)))
          (is (not= (:pgid target) (:pgid escaped)))
          ;; No shutdown hook or cancellation API is called in the owner.
          (.destroyForcibly ^Process @owner)
          (is (.waitFor ^Process @owner 5 TimeUnit/SECONDS))
          (is (= 137 (.exitValue ^Process @owner)))
          (is (.waitFor sandbox 5 TimeUnit/SECONDS))
          (is (not (live? (:pid init))))
          (is (not (live? (:pid target))))
          (is (not (live? (:pid escaped))))
          (loop [n 0]
            (when (and (< n 300) (live? (:pid watcher)))
              (Thread/sleep 10) (recur (inc n))))
          (is (not (live? (:pid watcher))))))
      (finally
        (when-let [^Process p @owner]
          (when (.isAlive p) (.destroyForcibly p))
          (.waitFor p 5 TimeUnit/SECONDS))
        (spit (io/file root "stop") "stop")
        (when-not (.waitFor sandbox 5 TimeUnit/SECONDS) (.destroyForcibly sandbox))
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest owner-pidfd-detects-death-even-while-control-pipe-remains-open
  (let [root (.toFile (Files/createTempDirectory "shard-owner-pipe-" (make-array FileAttribute 0)))
        sandbox (.start (ProcessBuilder. ["setsid" "unshare" "-Urpf" "python3" "-c" fixture-script (str root)]))
        owner (atom nil)
        fixture (str "import os, pathlib, subprocess, sys, time\n"
                     "root = pathlib.Path(sys.argv[1])\n"
                     "w = subprocess.Popen(['python3', '-I', '-c', sys.argv[2], str(os.getpid()), *sys.argv[3:]], stdin=subprocess.PIPE, stdout=subprocess.PIPE)\n"
                     "ready = w.stdout.readline().decode().split()\n"
                     "assert ready[0] == 'READY'\n"
                     "keeper = os.fork()\n"
                     "if keeper == 0:\n"
                     "    for i in range(1500):\n"
                     "        if (root / 'keeper-stop').exists(): break\n"
                     "        time.sleep(.01)\n"
                     "    os._exit(0)\n"
                     "(root / 'owner-ready.tmp').write_text('{:keeper %d :init-pid %s :watcher %d}' % (keeper, ready[1], w.pid))\n"
                     "(root / 'owner-ready.tmp').rename(root / 'owner-ready')\n"
                     "time.sleep(20)\n")]
    (try
      (let [target (read-ready root "target") escaped (read-ready root "escaped")
            init (read-ready root "init") script @(ns-resolve 'shard.runtime.pid-namespace 'watcher-script)]
        (reset! owner (.start (ProcessBuilder. (into ["python3" "-I" "-c" fixture (str root) script]
                                                     (mapv #(str (get target %)) [:pid :start-ticks :pgid :namespace-pid])))))
        (let [{:keys [keeper init-pid watcher]} (read-ready root "owner-ready")]
          (is (= (:pid init) init-pid))
          (is (live? keeper))
          (is (live? watcher))
          (is (live? (:pid escaped)))
          (.destroyForcibly ^Process @owner)
          (is (.waitFor ^Process @owner 5 TimeUnit/SECONDS))
          (is (.waitFor sandbox 5 TimeUnit/SECONDS))
          (is (live? keeper) "Inherited pipe writer remains open")
          (is (not (live? (:pid init))))
          (is (not (live? (:pid target))))
          (is (not (live? (:pid escaped))))
          (loop [n 0]
            (when (and (< n 300) (live? watcher))
              (Thread/sleep 10) (recur (inc n))))
          (is (not (live? watcher)))))
      (finally
        (spit (io/file root "keeper-stop") "stop")
        (when-let [^Process p @owner]
          (when (.isAlive p) (.destroyForcibly p))
          (.waitFor p 5 TimeUnit/SECONDS))
        (spit (io/file root "stop") "stop")
        (when-not (.waitFor sandbox 5 TimeUnit/SECONDS) (.destroyForcibly sandbox))
        (when (.isFile (io/file root "owner-ready"))
          (let [keeper (:keeper (read-ready root "owner-ready"))]
            (loop [n 0]
              (when (and (< n 100) (live? keeper))
                (Thread/sleep 10) (recur (inc n))))))
        (doseq [f (reverse (file-seq root))] (.delete f))))))
