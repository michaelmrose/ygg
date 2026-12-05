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
        pin! (ns-resolve 'shard.runtime.jvm-session 'pin-namespace!)
        verify! (ns-resolve 'shard.runtime.jvm-session 'verify-process-termination!)]
    (try
      (let [target (read-ready root "target") escaped (read-ready root "escaped") init (read-ready root "init")
            session {:process p :process-group (.pid p) :admitted? true
                     :attested-host-pid (atom (:pid target))}]
        (is (= 1 (:namespace-pid init)))
        (is (not= (:pgid target) (:pgid escaped)))
        (is (live? (:pid escaped)))
        (is (thrown? clojure.lang.ExceptionInfo (custody/watch! (update target :start-ticks inc))))
        (reset! watcher (pin! session (:namespace-pid target)))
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
