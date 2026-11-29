(ns shard-test
  "Black-box regression tests for the standalone Shard executable.

  The suite exercises the actual CLI with a disposable job basket and
  independent worker processes. The orchestration test uses a fake Ygg
  executable backed by disposable Git clones; it never calls host ZFS.
  Run with `bb test` from the combined Ygg/Shard repository root."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing run-tests]])
  (:import [java.nio.file Files LinkOption]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent TimeUnit]
           [java.lang ProcessBuilder ProcessBuilder$Redirect]))

(def ^:private attrs (make-array FileAttribute 0))
(def ^:private no-follow (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))

;; v1108: A namespace-capable test double is installed in every disposable
;; fixture, rather than implicitly depending on a host bwrap installation.
;; This launcher creates actual Linux user/net/PID/mount namespaces and
;; brings up private loopback; it does NOT claim Bubblewrap's read-only host
;; mount semantics. Native mount/Playwright acceptance remains separate.
;; The production Shard executable is never modified or bypassed.
(def ^:dynamic *fixture-bin* nil)

(def ^:private scratch-namespace-bwrap-shim
  (str "#!/usr/bin/env python3\n"
       "import os, sys, subprocess\n"
       "argv=sys.argv[1:]\n"
       "if '--' not in argv: sys.exit(91)\n"
       "for flag in ('--unshare-user','--unshare-net','--unshare-pid',\n"
       "             '--unshare-ipc','--ro-bind','--bind','--proc','--dev'):\n"
       "    if flag not in argv: sys.exit(92)\n"
       "command=argv[argv.index('--')+1:]\n"
       "if not command: sys.exit(93)\n"
       "inner = '''import os,sys,subprocess\n"
       "subprocess.run(['ip','link','set','lo','up'],check=True)\n"
       "target=os.environ.get('SHARD_TEST_SCRATCH_READONLY','')\n"
       "if target:\n"
       "    if target not in ('/tmp','/dev/shm'): sys.exit(94)\n"
       "    subprocess.run(['mount','--bind',target,target],check=True)\n"
       "    subprocess.run(['mount','-o','remount,bind,ro',target],check=True)\n"
       "os.execvp(sys.argv[1],sys.argv[1:])\n"
       "'''\n"
       "command=['unshare','--user','--map-root-user','--net','--pid',\n"
       "         '--mount','--fork','python3','-c',inner]+command\n"
       "os.execvp(command[0],command)\n"))

(defn- file [& xs] (apply io/file xs))
(defn- exists? [f] (Files/exists (.toPath (io/file f)) no-follow))
(defn- remove-tree! [root]
  (when (exists? root)
    (with-open [paths (Files/walk (.toPath (io/file root))
                                  (make-array java.nio.file.FileVisitOption 0))]
      (doseq [p (reverse (sort-by #(.getNameCount %) (iterator-seq (.iterator paths))))]
        (Files/deleteIfExists p)))))

(defn- bb! []
  (or (System/getenv "SHARD_TEST_BB") "bb"))

(defn- shard! []
  (let [f (.getCanonicalFile (file (System/getProperty "user.dir") "shard"))]
    (when-not (.isFile f)
      (throw (ex-info "Run Shard tests from the combined Ygg/Shard repository root"
                      {:expected (str f)})))
    (str f)))

(defn- exec!
  "Bounded external process. All children are CLI commands, not test JVM internals."
  [cwd argv env & [max-ms]]
  (let [log (Files/createTempFile "shard-test-output-" ".log" attrs)
        builder (ProcessBuilder. ^java.util.List (vec argv))]
    (.directory builder (io/file cwd))
    (.redirectErrorStream builder true)
    (.redirectOutput builder (ProcessBuilder$Redirect/to (.toFile log)))
    (when *fixture-bin*
      (.put (.environment builder) "PATH"
            (str *fixture-bin* java.io.File/pathSeparator
                 (System/getenv "PATH"))))
    (doseq [[key value] env]
      (.put (.environment builder) (name key) (str value)))
    (try
      (let [process (.start builder)
            finished? (.waitFor process (long (or max-ms 30000)) TimeUnit/MILLISECONDS)]
        (when-not finished?
          (.destroyForcibly process)
          (.waitFor process 5 TimeUnit/SECONDS))
        {:exit (if finished? (.exitValue process) :test-subprocess-timeout)
         :out (slurp (.toFile log))})
      (finally (Files/deleteIfExists log)))))

(defn- fixture
  ([] (fixture nil))
  ([parent]
  (let [base (.toFile (if parent
                       (Files/createTempDirectory (.toPath (file parent)) "ygg-a-" attrs)
                       (Files/createTempDirectory "shard-regression-" attrs)))
        project (file base "project")
        workspace (file base "workspace")
        bin (file base "bin")
        run (file base "run")]
    (doseq [d [project workspace bin]] (.mkdirs d))
    (let [launcher (file bin "bwrap")]
      (spit launcher scratch-namespace-bwrap-shim)
      (when-not (.setExecutable launcher true)
        (throw (ex-info "Cannot install namespace-capable test launcher"
                        {:path (str launcher)}))))
    {:base base :project project :workspace workspace :bin bin :run run
     :shard (shard!) :bb (bb!)})))

(defn- with-fixture [f]
  (let [fx (fixture)
        prior-script (System/getProperty "babashka.file")]
    (try
      ;; Embedded production Shard functions resolve their trusted source
      ;; relative to babashka.file, just as the real CLI does.  Ensure the
      ;; fixture supplies that context, then restore it for other suites.
      (System/setProperty "babashka.file" (:shard fx))
      (binding [*fixture-bin* (.getAbsolutePath (:bin fx))]
        (f fx))
      (finally
        (if prior-script
          (System/setProperty "babashka.file" prior-script)
          (System/clearProperty "babashka.file"))
        (remove-tree! (:base fx))))))

(defn- invoke [fx & args]
  (exec! (:project fx) (into [(:bb fx) (:shard fx)] args) {}))

(defn- job
  ([id command] (job id command []))
  ([id command dependencies]
   {:id id :gate :test :runtime :jvm :unit {:type :namespace}
    :command command :depends-on dependencies
    :timeout-ms 5000 :requires #{}}))

(defn- configure! [fx jobs]
  (let [cfg (file (:base fx) "config.edn")]
    (spit cfg
          (pr-str {:version 1
                   :project-root (.getCanonicalPath (:project fx))
                   :runtimes {:jvm {:identity "jvm-for-test" :capabilities #{}}}
                   :jobs jobs}))
    cfg))

(defn- enumerate! [fx jobs]
  (let [cfg (configure! fx jobs)
        result (invoke fx "enumerate" (str cfg) (str (:run fx)))]
    (is (= 0 (:exit result)) (str "enumerate failed: " (:out result)))
    result))

(defn- read-manifest [fx]
  (edn/read-string (slurp (file (:run fx) "jobs.edn"))))

(defn- worker [fx]
  (invoke fx "worker" (str (:run fx)) (str (:workspace fx)) "jvm" "5000"))

(defn- report [fx]
  (let [result (invoke fx "report" (str (:run fx)) "--edn")]
    (assoc result :edn (when-not (str/blank? (:out result))
                         (try (edn/read-string (:out result))
                              (catch Exception _ nil))))))

(defn- results [fx]
  (into {}
        (for [f (or (.listFiles (file (:run fx) "results")) [])
              :when (str/ends-with? (.getName f) ".edn")]
          [(.getName f) (edn/read-string (slurp f))])))

(deftest enumeration-is-immutable-and-rejects-invalid-graphs
  (with-fixture
    (fn [fx]
      (let [jobs [(job "b" ["bash" "-c" "true"] ["a"])
                  (job "a" ["bash" "-c" "true"])]
            initial (enumerate! fx jobs)
            manifest (read-manifest fx)]
        (is (= 2 (count (:jobs manifest))))
        (is (= ["a" "b"] (mapv :id (:jobs manifest))))
        (is (re-matches #"[0-9a-f]{64}" (:inventory-sha256 manifest)))
        (is (every? #(.isDirectory (file (:run fx) %))
                    ["claims" "results" "logs"]))
        (is (not= 0 (:exit (invoke fx "enumerate"
                                    (str (file (:base fx) "config.edn"))
                                    (str (:run fx))))))
        (is (= (:inventory-sha256 manifest) (:inventory-sha256 (read-manifest fx)))))))
  (doseq [[label jobs]
          [["duplicate IDs" [(job "a" ["true"]) (job "a" ["true"])]]
           ["unknown dependency" [(job "a" ["true"] ["missing"])]]
           ["cyclic dependencies" [(job "a" ["true"] ["b"])
                                   (job "b" ["true"] ["a"])]]
           ["invalid job ID" [(job "../unsafe" ["true"])]]
           ["missing command" [(job "a" [])]]]]
    (with-fixture
      (fn [fx]
        (testing label
          (let [cfg (configure! fx jobs)
                r (invoke fx "enumerate" (str cfg) (str (:run fx)))]
            (is (not= 0 (:exit r)))
            (is (not (exists? (file (:run fx) "jobs.edn"))))))))))

(deftest independent-workers-claim-each-job-exactly-once
  (with-fixture
    (fn [fx]
      (enumerate! fx
                  (vec (for [n (range 1 17)]
                         (job (format "job-%02d" n)
                              ["bash" "-c" "printf ok; sleep 0.04"]))))
      (let [workers (doall (mapv (fn [_] (future (worker fx))) (range 4)))
            exits (mapv #(deref % 40000 ::deadline) workers)
            report (report fx)
            outcomes (vals (results fx))]
        (is (every? #(and (map? %) (= 0 (:exit %))) exits)
            (pr-str exits))
        (is (= 0 (:exit report)) (:out report))
        (is (= :pass (get-in report [:edn :overall])))
        (is (= 16 (count outcomes)))
        (is (= 16 (count (distinct (map :id outcomes)))))
        (is (every? #(= :passed (:status %)) outcomes))
        (is (= 16 (count (or (.listFiles (file (:run fx) "claims")) []))))
        (is (= 16 (get-in report [:edn :counts :passed])))))))

(deftest failures-timeouts-and-blocked-prerequisites-do-not-stop-workers
  (with-fixture
    (fn [fx]
      (enumerate! fx
                  [(job "a-pass" ["bash" "-c" "echo success"])
                   (job "b-fail" ["bash" "-c" "exit 17"])
                   (job "c-block" ["bash" "-c" "exit 99"] ["b-fail"])
                   (assoc (job "d-timeout" ["bash" "-c" "sleep 4"]) :timeout-ms 120)
                   (job "e-after" ["bash" "-c" "echo still-running"])])
      (let [worker-result (worker fx)
            report-result (report fx)
            outcomes (into {} (map (fn [[_ r]] [(:id r) r]) (results fx)))]
        (is (= 0 (:exit worker-result)) (:out worker-result))
        (is (= 1 (:exit report-result)))
        (is (= :fail (get-in report-result [:edn :overall])))
        (is (= :passed (get-in outcomes ["a-pass" :status])))
        (is (= :failed (get-in outcomes ["b-fail" :status])))
        (is (= 17 (get-in outcomes ["b-fail" :exit-code])))
        (is (= :blocked (get-in outcomes ["c-block" :status])))
        (is (= ["b-fail"] (get-in outcomes ["c-block" :blocked-by])))
        (is (= :timed-out (get-in outcomes ["d-timeout" :status])))
        (is (= :passed (get-in outcomes ["e-after" :status])))
        (doseq [id ["a-pass" "b-fail" "d-timeout" "e-after"]]
          (let [start (edn/read-string
                        (slurp (file (:run fx) "claims" id "start.edn")))
                result (outcomes id)
                entry (some #(when (= id (:id %)) %)
                            (get-in report-result [:edn :jobs]))]
            (is (= :shard/job-start (:format start)))
            (is (= id (:id start)))
            (is (= (select-keys result [:worker-id :started-at])
                   (select-keys start [:worker-id :started-at])))
            (is (= (select-keys start [:started-at :worker-id :timeout-ms])
                   (:start-evidence entry)))))
        (is (not (exists? (file (:run fx) "claims" "c-block" "start.edn"))))
        (is (= {"a-pass" :completed
                "b-fail" :completed
                "c-block" :blocked
                "d-timeout" :timed-out
                "e-after" :completed}
               (into {} (map (juxt :id :execution-outcome))
                     (get-in report-result [:edn :jobs]))))))))

(defn- seed-explain-result!
  "A validated immutable receipt fixture; no sandbox process is needed to
  test a read-only reporter. Worker execution has separate regression tests."
  [fx id status contents & [blocked-by]]
  (let [run (:run fx)
        manifest (read-manifest fx)
        result (cond-> {:format :shard/job-result :version 1
                        :inventory-sha256 (:inventory-sha256 manifest)
                        :id id :runtime :jvm
                        :worker-id "report-test-worker"
                        :started-at "2026-10-28T00:00:00Z"
                        :completed-at "2026-10-28T00:00:01Z"
                        :log (str "logs/" id ".log")
                        :status status
                        :exit-code (case status :passed 0 :failed 2 nil)
                        :duration-ms 1000}
                 (= status :blocked) (assoc :blocked-by blocked-by))]
    (.mkdir (file run "claims" id))
    (spit (file run "logs" (str id ".log")) contents)
    (spit (file run "results" (str id ".edn")) (pr-str result))))

(deftest explain-enumerates-log-failures-and-runs-automatically
  (with-fixture
    (fn [fx]
      (enumerate! fx
                  [(job "alpha" ["bash" "-c" "exit 2"])
                   (job "beta" ["bash" "-c" "exit 3"])
                   (job "gamma" ["bash" "-c" "exit 4"] ["alpha"])
                   (job "good" ["bash" "-c" "true"])])
      (seed-explain-result! fx "alpha" :failed
                            (str "ERROR in (first-case) (file.clj:12)\n"
                                 "  actual: Chromium launch failed\n"
                                 "Caused by: TargetClosedError\n"
                                 "  signal=SIGTRAP\n"
                                 "ERROR in (second-case) (file.clj:15)\n"
                                 "  actual: Chromium launch failed\n"))
      (seed-explain-result! fx "beta" :failed "FAIL: assertion mismatch\n")
      (seed-explain-result! fx "gamma" :blocked
                            "Blocked by unsuccessful prerequisite(s): [alpha]\n"
                            ["alpha"])
      (seed-explain-result! fx "good" :passed "passed\n")
      (let [r (invoke fx "explain" (str (:run fx)))
            automatic (invoke fx "report" (str (:run fx)))
            machine (report fx)]
        (is (= 0 (:exit r)) (:out r))
        (is (= 1 (:exit automatic)))
        (is (= 1 (:exit machine)))
        (is (= :fail (get-in machine [:edn :overall])))
        (is (str/includes? (:out r) "YGG EXPLAIN 3 unsuccessful job(s)"))
        (is (str/includes? (:out r) "1. alpha [failed]"))
        (is (str/includes? (:out r) "2. beta [failed]"))
        (is (str/includes? (:out r) "3. gamma [blocked]"))
        (is (str/includes? (:out r) "Failure entries: 2"))
        (is (str/includes? (:out r) "first-case"))
        (is (str/includes? (:out r) "second-case"))
        (is (str/includes? (:out r) "Blocked by: alpha"))
        (is (str/includes? (:out r) "signal=SIGTRAP"))
        (is (str/includes? (:out automatic) "YGG EXPLAIN"))
        (is (not (str/includes? (:out automatic) "4. good")))
        (is (not (str/includes? (:out machine) "YGG EXPLAIN")))))))

(deftest explain-keeps-valid-results-and-symlink-safety
  (with-fixture
    (fn [fx]
      (enumerate! fx [(job "a" ["bash" "-c" "echo fine"])])
      (seed-explain-result! fx "a" :passed "fine\n")
      (let [r (invoke fx "explain" (str (:run fx)))]
        (is (= 0 (:exit r)) (:out r))
        (is (str/includes? (:out r) "0 unsuccessful job(s)")))
      (let [log (file (:run fx) "logs" "a.log")]
        (Files/delete (.toPath log))
        (Files/createSymbolicLink (.toPath log)
                                  (.toPath (file (:run fx) "jobs.edn")) attrs)
        (is (= 2 (:exit (invoke fx "explain" (str (:run fx)))))
            "Explain must not bypass validated receipt/log safety")))))

(deftest timed-out-child-process-cannot-continue-running-in-workspace
  (with-fixture
    (fn [fx]
      (enumerate! fx [(assoc (job "a" ["bash" "-c"
                                          "(sleep 0.6; echo escaped > escaped.txt) & wait"])
                                    :timeout-ms 100)])
      (is (= 0 (:exit (worker fx))))
      (Thread/sleep 800)
      (is (not (exists? (file (:workspace fx) "escaped.txt")))
          "Timeout must kill the entire session, not just the parent shell")
      (is (= :timed-out (:status (edn/read-string
                                  (slurp (file (:run fx) "results" "a.edn")))))))))

(deftest abandoned-claim-is-reported-but-never-stolen
  (with-fixture
    (fn [fx]
      (enumerate! fx [(job "unclaimed" ["bash" "-c" "echo yes"])
                      (job "abandoned" ["bash" "-c" "echo no"])] )
      (.mkdir (file (:run fx) "claims" "abandoned"))
      (is (= 0 (:exit (worker fx))))
      (let [r (report fx)]
        (is (= 1 (:exit r)))
        (is (= :incomplete (get-in r [:edn :overall])))
        (is (= 1 (get-in r [:edn :counts :claimed-without-result])))
        (is (= 1 (get-in r [:edn :counts :passed])))
        (is (not (exists? (file (:run fx) "results" "abandoned.edn"))))
        (is (= {"abandoned" :unresolved "unclaimed" :completed}
               (into {} (map (juxt :id :execution-outcome))
                     (get-in r [:edn :jobs]))))))))

(deftest execution-outcomes-do-not-infer-timeouts-from-missing-receipts
  (with-fixture
    (fn [fx]
      (enumerate! fx [(assoc (job "claimed" ["true"]) :timeout-ms 100)
                      (job "dependent" ["true"] ["claimed"])
                      (job "ready" ["true"])])
      (let [claim (file (:run fx) "claims" "claimed")]
        (is (.mkdir claim))
        (Files/setLastModifiedTime (.toPath claim)
                                   (java.nio.file.attribute.FileTime/fromMillis
                                     (- (System/currentTimeMillis) 60000))))
      (let [r (report fx)
            entries (into {} (map (juxt :id identity))
                          (get-in r [:edn :jobs]))]
        (is (= 1 (:exit r)))
        (is (= :incomplete (get-in r [:edn :overall])))
        (is (= :unresolved (get-in entries ["claimed" :execution-outcome])))
        (is (= :not-started (get-in entries ["dependent" :execution-outcome])))
        (is (= :not-started (get-in entries ["ready" :execution-outcome])))
        (is (not (contains? (entries "claimed") :duration-ms)))
        (is (= 0 (get-in r [:edn :counts :timed-out])))))))

(deftest durable-start-evidence-does-not-imply-completion
  (with-fixture
    (fn [fx]
      (enumerate! fx [(assoc (job "started" ["true"]) :timeout-ms 100)
                      (job "claimed-only" ["true"])])
      (let [run (:run fx)
            claim (file run "claims" "started")
            f (file claim "start.edn")
            start {:format :shard/job-start :version 1
                   :inventory-sha256 (:inventory-sha256 (read-manifest fx))
                   :id "started" :runtime :jvm :worker-id "worker-a"
                   :started-at "2026-10-28T00:00:00Z" :timeout-ms 100}]
        (is (.mkdir claim))
        (is (.mkdir (file run "claims" "claimed-only")))
        (spit f (pr-str start))
        (let [r (report fx)
              entries (into {} (map (juxt :id identity)) (get-in r [:edn :jobs]))]
          (is (= :incomplete (get-in r [:edn :overall])))
          (is (= :unresolved (get-in entries ["started" :execution-outcome])))
          (is (= (select-keys start [:started-at :worker-id :timeout-ms])
                 (get-in entries ["started" :start-evidence])))
          (is (not (contains? (entries "claimed-only") :start-evidence)))
          (is (not (contains? (entries "started") :duration-ms))))
        (doseq [invalid [(assoc start :timeout-ms 999)
                         (assoc start :id "claimed-only")
                         (assoc start :started-at "not-a-timestamp")]]
          (spit f (pr-str invalid))
          (let [r (report fx)]
            (is (not= 0 (:exit r)))
            (is (nil? (:edn r)))))))))

(deftest reporter-rejects-tampered-results-and-unsafe-artifacts
  (doseq [[label mutation]
          [["mismatched runtime"
            (fn [fx] (let [f (file (:run fx) "results" "a.edn")]
                       (spit f (pr-str (assoc (edn/read-string (slurp f))
                                              :runtime :forged)))))]
           ["bad passed exit code"
            (fn [fx] (let [f (file (:run fx) "results" "a.edn")]
                       (spit f (pr-str (assoc (edn/read-string (slurp f))
                                              :exit-code 9)))))]
           ["missing log"
            (fn [fx] (Files/delete (.toPath (file (:run fx) "logs" "a.log"))))]
           ["unexpected result"
            (fn [fx] (spit (file (:run fx) "results" "unexpected.edn") "{}"))]
           ["unclaimed result"
            (fn [fx] (remove-tree! (file (:run fx) "claims" "a")))]
           ["symlinked log"
            (fn [fx] (let [log (file (:run fx) "logs" "a.log")]
                       (Files/delete (.toPath log))
                       (Files/createSymbolicLink (.toPath log)
                                                 (.toPath (file (:run fx) "jobs.edn"))
                                                 attrs)))]]]
    (with-fixture
      (fn [fx]
        (testing label
          (enumerate! fx [(job "a" ["bash" "-c" "echo fine"])])
          (is (= 0 (:exit (worker fx))))
          (mutation fx)
          (let [r (report fx)]
            (is (= 2 (:exit r)) (str label " " (:out r)))))))))

(deftest modified-manifest-is-refused-before-claiming
  (with-fixture
    (fn [fx]
      (enumerate! fx [(job "a" ["bash" "-c" "echo original"])])
      (let [f (file (:run fx) "jobs.edn")
            manifest (edn/read-string (slurp f))
            changed (update-in manifest [:jobs 0 :command]
                               (constantly ["bash" "-c" "echo substituted"]))]
        (spit f (pr-str changed))
        (is (= 2 (:exit (worker fx)))
            "A changed job command must not execute under the old fingerprint")
        (is (= 2 (:exit (report fx)))
            "A forged manifest must not produce a successful report")
        (is (empty? (or (.listFiles (file (:run fx) "claims")) [])))))))

(deftest unfinished-result-publication-prevents-a-green-report
  (with-fixture
    (fn [fx]
      (enumerate! fx [(job "a" ["bash" "-c" "true"])])
      (is (= 0 (:exit (worker fx))))
      (let [p (file (:run fx) "results"
                    ".a.12345678-1234-1234-1234-123456789abc.tmp")]
        (spit p "{:incomplete true}")
        (let [r (report fx)]
          (is (= 1 (:exit r)))
          (is (= :incomplete (get-in r [:edn :overall])))
          (is (= 1 (count (get-in r [:edn :unpublished])))))))))

(deftest malformed-cli-invocations-refuse-without-running-tests
  (with-fixture
    (fn [fx]
      (doseq [args [["run" "--workers" "0"]
                    ["run" "--workers" "257"]
                    ["run" "--workers" "not-a-number"]
                    ["run" "--workers" "2" "--workers" "3"]
                    ["worker"] ["report"] ["enumerate"]]]
        (let [r (apply invoke fx args)]
          (is (= 2 (:exit r)) (pr-str args)))))))

(def ^:private fake-ygg
  "#!/usr/bin/env python3
import pathlib, sys, subprocess, shutil
root = pathlib.Path.cwd()
args = sys.argv[1:]
base = root / '.ygg'
state = base / 'fake-workers'
workers = base / 'workers'
if args == ['status', '--edn']:
    if state.exists():
        n = int(state.read_text())
        cs = ' '.join('{:dataset \"fake/clone%d\" :mountpoint \"%s\" :guid \"clone-guid%d\" :mounted? true}' % (i, workers / str(i), i) for i in range(1, n + 1))
        print('{:version 1 :status :ready :source-path \"%s\" :source-dataset \"fake\" :run-id \"fixed-mock-run\" :snapshot \"fake@snapshot\" :snapshot-guid \"snapshot-guid\" :clones [%s]}' % (root, cs))
    else:
        print('{:version 1 :status :idle :source-path \"%s\" :source-dataset \"fake\" :clones []}' % root)
elif 'create' in args:
    n = int(args[args.index('-n') + 1])
    workers.mkdir(parents=True, exist_ok=True)
    for i in range(1, n + 1):
        dest = workers / str(i)
        subprocess.run(['git', 'clone', '-q', '--no-local', str(root), str(dest)], check=True)
    state.write_text(str(n))
elif args == ['clean']:
    for item in workers.iterdir():
        if item.is_dir():
            shutil.rmtree(item)
    state.unlink()
else:
    sys.exit(2)
")

(defn- run-git! [fx & args]
  (let [r (exec! (:project fx) (into ["git"] args) {})]
    (is (= 0 (:exit r)) (str args " " (:out r)))
    r))

(defn- git-project! [fx inventory]
  (let [root (:project fx)
        f (file root "inventory.clj")]
    (spit f (str "(prn " (pr-str {:jobs inventory}) ")\n"))
    (run-git! fx "init" "-q")
    (run-git! fx "add" "inventory.clj")
    (run-git! fx "-c" "user.name=ShardTest" "-c"
              "user.email=shard@example.invalid" "commit" "-qm" "fixture")
    root))

(defn- ygg-shim! [fx]
  (let [f (file (:bin fx) "ygg")
        bb-executable (file (:bb fx))]
    (spit f fake-ygg)
    (is (.setExecutable f true))
    ;; The Shard worker is launched via #!/usr/bin/env bb. When the test
    ;; caller specifies an absolute SHARD_TEST_BB, make it discoverable by
    ;; child workers as well as by the outer test process.
    (when (.isFile bb-executable)
      (Files/createSymbolicLink (.toPath (file (:bin fx) "bb"))
                                (.toPath (.getCanonicalFile bb-executable)) attrs))
    {"PATH" (str (.getAbsolutePath (:bin fx)) java.io.File/pathSeparator
                 (System/getenv "PATH"))}))

(deftest end-to-end-run-uses-verified-clones-and-reports-execution
  (doseq [[label commands expected]
          [["all-pass" [["bash" "-c" "echo good"]
                         ["bash" "-c" "echo good2"]] 0]
           ["failed-test" [["bash" "-c" "exit 3"]
                            ["bash" "-c" "echo continues"]] 1]]]
    (with-fixture
      (fn [fx]
        (testing label
          (git-project! fx (mapv (fn [i cmd] (job (str "job" i) cmd))
                                 (range) commands))
          (let [env (ygg-shim! fx)
                cmd [(:bb fx) (:shard fx) "run" "--workers" "2"
                     "--inventory" (:bb fx) "inventory.clj"]
                r (exec! (:project fx) cmd env 45000)
                run (file (:project fx) ".ygg" "runs" "run-fixed-mock-run")
                result-files (or (.listFiles (file run "results")) [])]
            (is (= expected (:exit r)) (:out r))
            (is (exists? (file run "jobs.edn")))
            (is (exists? (file run "source.edn")))
            (is (= expected (if (str/includes? (:out r) "SHARD REPORT pass") 0 1)))
            (is (not (exists? (file (:project fx) ".ygg" "fake-workers"))))
            (is (empty? (or (.listFiles (file (:project fx) ".ygg" "workers")) [])))
            (is (= 2 (count (filter #(str/ends-with? (.getName %) ".edn")
                                    result-files))))))))))

(deftest run-rejects-dirty-repository-before-creating-workspaces
  (with-fixture
    (fn [fx]
      (git-project! fx [(job "one" ["bash" "-c" "true"])])
      (spit (file (:project fx) "uncommitted.txt") "dirty")
      (let [env (ygg-shim! fx)
            r (exec! (:project fx)
                     [(:bb fx) (:shard fx) "run" "--workers" "1"
                      "--inventory" (:bb fx) "inventory.clj"] env)]
        (is (= 2 (:exit r)) (:out r))
        (is (str/includes? (:out r) "changes outside .ygg"))
        (is (not (exists? (file (:project fx) ".ygg" "fake-workers"))))))))

;; The regression cases below deliberately set a short MAX-IDLE-MS (rather
;; than sleeping for the production default of 60 seconds). The worker must
;; decide whether unfinished work can make progress, not simply time out.
(defn- enumerate-runtimes!
  [fx jobs]
  (let [config (file (:base fx) "config.edn")]
    (spit config
          (pr-str {:version 1
                   :project-root (.getCanonicalPath (:project fx))
                   :runtimes {:jvm {:identity "jvm-test" :capabilities #{}}
                              :node {:identity "node-test" :capabilities #{}}}
                   :jobs jobs}))
    (let [result (invoke fx "enumerate" (str config) (str (:run fx)))]
      (is (= 0 (:exit result)) (str "enumerate failed: " (:out result)))
      result)))

(defn- runtime-worker
  [fx workspace runtime idle-ms]
  (exec! (:project fx)
         [(:bb fx) (:shard fx) "worker" (str (:run fx))
          (str workspace) (name runtime) (str idle-ms)]
         {} 12000))

(defn- await-file!
  "Bounded synchronization with the prerequisite process; no timing guess."
  [path max-ms]
  (let [deadline (+ (System/nanoTime) (* 1000000 max-ms))]
    (loop []
      (if (exists? path)
        true
        (if (< (System/nanoTime) deadline)
          (do (Thread/sleep 15) (recur))
          false)))))

(defn- lifecycle-jobs
  [parent-command child-command]
  [(assoc (job "parent" parent-command) :timeout-ms 4000)
   (assoc (job "dependent" child-command ["parent"])
          :runtime :node :timeout-ms 4000)])

(deftest long-running-cross-runtime-prerequisite-does-not-retire-dependent-worker
  (with-fixture
    (fn [fx]
      (let [node-workspace (file (:base fx) "node-workspace")
            marker (file (:workspace fx) "parent-started")]
        (.mkdirs node-workspace)
        (enumerate-runtimes!
          fx (lifecycle-jobs
               ["bash" "-c" "touch parent-started; sleep 0.85; echo completed"]
               ["bash" "-c" "echo child-completed"] ))
        (let [parent (future (runtime-worker fx (:workspace fx) :jvm 100))]
          (is (await-file! marker 4000)
              "The JVM prerequisite must have started before the Node worker")
          (let [dependent (runtime-worker fx node-workspace :node 100)
                parent-result (deref parent 10000 ::deadline)
                outcomes (into {} (map (fn [[_ r]] [(:id r) r]) (results fx)))
                summary (report fx)]
            (is (map? parent-result) (pr-str parent-result))
            (is (= 0 (:exit parent-result)) (pr-str parent-result))
            (is (= 0 (:exit dependent)) (:out dependent))
            (is (str/includes? (:out dependent) "SHARD JOB dependent passed")
                (:out dependent))
            (is (not (str/includes? (:out dependent) "SHARD WORKER IDLE")))
            (is (= :passed (get-in outcomes ["parent" :status])))
            (is (= :passed (get-in outcomes ["dependent" :status])))
            (is (= 0 (:exit summary)) (:out summary))
            (is (= :pass (get-in summary [:edn :overall])))))))))

(deftest failed-cross-runtime-prerequisite-is-blocked-after-long-wait
  (with-fixture
    (fn [fx]
      (let [node-workspace (file (:base fx) "node-workspace")
            marker (file (:workspace fx) "parent-started")
            forbidden (file node-workspace "dependent-should-not-run")]
        (.mkdirs node-workspace)
        (enumerate-runtimes!
          fx (lifecycle-jobs
               ["bash" "-c" "touch parent-started; sleep 0.75; exit 23"]
               ["bash" "-c" "touch dependent-should-not-run"] ))
        (let [parent (future (runtime-worker fx (:workspace fx) :jvm 100))]
          (is (await-file! marker 4000)
              "The failing prerequisite must be running before the Node worker")
          (let [dependent (runtime-worker fx node-workspace :node 100)
                parent-result (deref parent 10000 ::deadline)
                outcomes (into {} (map (fn [[_ r]] [(:id r) r]) (results fx)))
                summary (report fx)]
            (is (= 0 (:exit parent-result)) (pr-str parent-result))
            (is (= 0 (:exit dependent)) (:out dependent))
            (is (= :failed (get-in outcomes ["parent" :status])))
            (is (= 23 (get-in outcomes ["parent" :exit-code])))
            (is (= :blocked (get-in outcomes ["dependent" :status])))
            (is (= ["parent"] (get-in outcomes ["dependent" :blocked-by])))
            (is (not (exists? forbidden))
                "A blocked dependent must never execute its command")
            (is (str/includes? (:out dependent) "SHARD JOB dependent blocked"))
            (is (= 1 (:exit summary)) (:out summary))
            (is (= :fail (get-in summary [:edn :overall])))))))))

(deftest stale-abandoned-prerequisite-does-not-hold-idle-worker-indefinitely
  (with-fixture
    (fn [fx]
      (let [node-workspace (file (:base fx) "node-workspace")
            marker (file node-workspace "should-not-run")]
        (.mkdirs node-workspace)
        (enumerate-runtimes!
          fx (lifecycle-jobs
               ["bash" "-c" "true"]
               ["bash" "-c" "touch should-not-run"]))
        (let [claim (file (:run fx) "claims" "parent")]
          (is (.mkdir claim))
          (Files/setLastModifiedTime (.toPath claim)
                                     (java.nio.file.attribute.FileTime/fromMillis
                                       (- (System/currentTimeMillis) 20000)))
          (let [dependent (runtime-worker fx node-workspace :node 120)
                summary (report fx)]
            (is (= 0 (:exit dependent)) (:out dependent))
            (is (str/includes? (:out dependent) "SHARD WORKER IDLE")
                (:out dependent))
            (is (not (exists? marker)))
            (is (not (exists? (file (:run fx) "claims" "dependent"))))
            (is (= 1 (:exit summary)) (:out summary))
            (is (= :incomplete (get-in summary [:edn :overall])))
            (is (= 1 (get-in summary [:edn :counts :claimed-without-result])))
            (is (= 0 (get-in summary [:edn :counts :passed])))))))))

(deftest fully-claimed-work-lets-another-worker-retire-without-stealing
  (with-fixture
    (fn [fx]
      (enumerate! fx [(job "claimed" ["bash" "-c" "touch should-not-run"])])
      (is (.mkdir (file (:run fx) "claims" "claimed")))
      (let [r (invoke fx "worker" (str (:run fx))
                      (str (:workspace fx)) "jvm" "5000")
            summary (report fx)]
        (is (= 0 (:exit r)) (:out r))
        (is (str/includes? (:out r) "SHARD WORKER DRAINED") (:out r))
        (is (not (exists? (file (:workspace fx) "should-not-run"))))
        (is (not (exists? (file (:run fx) "results" "claimed.edn"))))
        (is (= 1 (:exit summary)) (:out summary))
        (is (= :incomplete (get-in summary [:edn :overall])))
        (is (= 1 (get-in summary [:edn :counts :claimed-without-result])))))))


;; v1082: interruption and detached-descendant regressions for Shard v1081.
;; Run commands through the public CLI. Never signal the test runner itself.
(defn- start-cli!
  [fx cwd args env]
  (let [out (file (:base fx) (str "shard-live-" (java.util.UUID/randomUUID) ".log"))
        builder (ProcessBuilder. ^java.util.List (vec args))]
    (.directory builder (io/file cwd))
    (.redirectErrorStream builder true)
    (.redirectOutput builder (ProcessBuilder$Redirect/to out))
    (when *fixture-bin*
      (.put (.environment builder) "PATH"
            (str *fixture-bin* java.io.File/pathSeparator
                 (System/getenv "PATH"))))
    (doseq [[key value] env]
      (.put (.environment builder) (name key) (str value)))
    {:process (.start builder) :log out}))

(defn- finish-cli!
  [started timeout-ms]
  (let [^Process process (:process started)
        finished? (.waitFor process (long timeout-ms) TimeUnit/MILLISECONDS)]
    (when-not finished?
      (.destroyForcibly process)
      (.waitFor process 5 TimeUnit/SECONDS))
    {:exit (if finished? (.exitValue process) :test-subprocess-timeout)
     :out (slurp (:log started))}))

(defn- terminate-cli! [started]
  (let [^Process p (:process started)]
    (when (.isAlive p) (.destroy p))
    (finish-cli! started 12000)))

(deftest interrupted-worker-kills-its-test-session-and-descendants
  (with-fixture
    (fn [fx]
      (let [marker (file (:workspace fx) "active-job-started")
            escaped (file (:workspace fx) "escaped-after-termination")]
        (enumerate! fx [(assoc (job "active"
                                     ["bash" "-c"
                                      "(sleep 1.6; touch escaped-after-termination) & touch active-job-started; wait"])
                               :timeout-ms 8000)])
        (let [started (start-cli! fx (:project fx)
                                  [(:bb fx) (:shard fx) "worker"
                                   (str (:run fx)) (str (:workspace fx)) "jvm" "100"]
                                  {})]
          (try
            (is (await-file! marker 5000) "Wait for the active test to start")
            (is (exists? (file (:run fx) "claims" "active" "session.edn"))
                "The process-group identity is recorded while the job runs")
            (let [terminated (terminate-cli! started)]
              (is (not= :test-subprocess-timeout (:exit terminated)) (:out terminated)))
            (Thread/sleep 1750)
            (is (not (exists? escaped))
                "SIGTERM must terminate the child in the detached test session")
            (is (not (exists? (file (:run fx) "results" "active.edn")))
                "Cancellation must never publish a successful test result")
            (let [summary (report fx)]
              (is (= 1 (:exit summary)) (:out summary))
              (is (= :incomplete (get-in summary [:edn :overall]))))
            (finally
              (when (.isAlive ^Process (:process started))
                (terminate-cli! started)))))))))

(deftest successful-job-reaps-background-descendants-before-reporting-pass
  (with-fixture
    (fn [fx]
      (let [escaped (file (:workspace fx) "escaped-after-success")]
        (enumerate! fx [(job "detached"
                             ["bash" "-c"
                              "(sleep 1.3; touch escaped-after-success) >/dev/null 2>&1 & echo completed"])] )
        (let [done (worker fx)
              record (get (results fx) "detached.edn")]
          (is (= 0 (:exit done)) (:out done))
          (is (= :passed (:status record)) (pr-str record))
          (is (exists? (file (:run fx) "claims" "detached" "session.edn")))
          (Thread/sleep 1450)
          (is (not (exists? escaped))
              "A successful shell must not leave background processes writing to clones")
          (is (= 0 (:exit (report fx)))))))))

(deftest interrupted-supervisor-keeps-clones-and-stops-active-job
  (with-fixture
    (fn [fx]
      (git-project! fx [(assoc (job "job0"
                                     ["bash" "-c"
                                      "(sleep 1.7; touch escaped-after-shutdown) & touch supervisor-job-started; wait"])
                               :timeout-ms 9000)])
      (let [env (ygg-shim! fx)
            cmd [(:bb fx) (:shard fx) "run" "--workers" "1"
                 "--inventory" (:bb fx) "inventory.clj"]
            started (start-cli! fx (:project fx) cmd env)
            clone (file (:project fx) ".ygg" "workers" "1")
            marker (file clone "supervisor-job-started")]
        (try
          (is (await-file! marker 7000) "Wait until supervisor's test has started")
          (let [terminated (terminate-cli! started)]
            (is (not= :test-subprocess-timeout (:exit terminated)) (:out terminated)))
          (is (exists? (file (:project fx) ".ygg" "fake-workers"))
              "The supervisor must not clean Ygg clones after interruption")
          (is (exists? clone) "The interrupted clone remains available")
          (Thread/sleep 1850)
          (is (not (exists? (file clone "escaped-after-shutdown")))
              "SIGTERM must reach worker and the test descendant")
          (let [run (file (:project fx) ".ygg" "runs" "run-fixed-mock-run")]
            (is (exists? (file run "claims" "job0" "session.edn")))
            (is (not (exists? (file run "results" "job0.edn")))
                "An interrupted job cannot be represented as passed"))
          (finally
            (when (.isAlive ^Process (:process started))
              (terminate-cli! started))))))))

(deftest invalid-test-session-evidence-forbids-supervisor-cleanup
  (with-fixture
    (fn [fx]
      ;; The Shard basket is read-only *inside* Bubblewrap. Corrupt the
      ;; evidence from the privileged host-side test harness while the job
      ;; waits inside its writable clone. Cleanup must still refuse it.
      (git-project! fx [(assoc (job "job0"
                                    ["bash" "-c"
                                     "touch session-job-ready; for i in $(seq 1 200); do test -e session-job-release && exit 0; sleep .05; done; exit 92"])
                               :timeout-ms 16000)])
      (let [env (ygg-shim! fx)
            cmd [(:bb fx) (:shard fx) "run" "--workers" "1"
                 "--inventory" (:bb fx) "inventory.clj"]
            started (start-cli! fx (:project fx) cmd env)
            run (file (:project fx) ".ygg" "runs" "run-fixed-mock-run")
            clone (file (:project fx) ".ygg" "workers" "1")
            session (file run "claims" "job0" "session.edn")]
        (try
          (is (await-file! (file clone "session-job-ready") 11000)
              "Test must be executing before host corrupts its session record")
          (is (await-file! session 3000)
              "Host can see the active session evidence")
          (when (exists? session)
            (spit session "invalid-session-data"))
          (spit (file clone "session-job-release") "release")
          (let [done (finish-cli! started 23000)]
            (is (= 2 (:exit done)) (:out done))
            (is (str/includes? (:out done) "Invalid job-session record") (:out done)))
          (is (exists? (file (:project fx) ".ygg" "fake-workers"))
              "Unsafe session evidence must prevent Ygg cleanup")
          (is (exists? clone))
          (is (exists? (file run "results" "job0.edn"))
              "Green job evidence cannot override unsafe cleanup evidence")
          (finally
            (when (.isAlive ^Process (:process started))
              (terminate-cli! started))))))))


;; v1091: Shard v1089 scoped, exactly-once preflight admission. Tests use the
;; real Shard executable and fake Gesso/Ygg CLIs. All events live outside the
;; Git checkout, so preflight cannot accidentally validate modified sources.
(def ^:private prepared-bb-shim
  "#!/usr/bin/env python3
import os, pathlib, sys, time
argv = sys.argv[1:]
if argv and os.path.realpath(argv[0]) == os.path.realpath(os.environ['SHARD_TEST_EXECUTABLE']):
    os.execv(os.environ['SHARD_TEST_REAL_BB'], [os.environ['SHARD_TEST_REAL_BB']] + argv)
root = pathlib.Path.cwd()
events = pathlib.Path(os.environ['SHARD_TEST_EVENTS'])
def emit(value):
    with events.open('a') as f:
        f.write(value + '\\n')
if len(argv) >= 2 and argv[0] == 'script/gesso_test.clj':
    mode = argv[1]
    if mode == 'preflight' and len(argv) == 2:
        emit('preflight:start')
        time.sleep(0.35)
        if os.environ.get('SHARD_TEST_PREFLIGHT_FAILURE') == '1':
            emit('preflight:failed')
            sys.exit(7)
        emit('preflight:passed')
        sys.exit(0)
    if mode == 'inventory:prepared' and len(argv) == 3:
        scope = argv[2]
        emit('inventory:start:' + scope)
        time.sleep(0.35)
        path = root / ('inventory-' + scope.replace(':', '_') + '.edn')
        if not path.is_file():
            emit('inventory:missing:' + scope)
            sys.exit(8)
        print(path.read_text(), end='')
        emit('inventory:passed:' + scope)
        sys.exit(0)
    if mode in ('gate:prepared', 'jvm:namespace:prepared') and len(argv) == 3:
        name = argv[2]
        binding = os.environ.get('GESSO_SHARD_PREFLIGHT_COMMIT')
        import subprocess
        head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
        emit('job:started:' + name)
        if binding != head:
            emit('job:unbound:' + name)
            sys.exit(9)
        if os.environ.get('SHARD_TEST_FAIL_TARGET') == name:
            emit('job:failed:' + name)
            sys.exit(11)
        if os.environ.get('SHARD_TEST_JOB_FAILURE') == '1':
            emit('job:failed:' + name)
            sys.exit(11)
        emit('job:passed:' + name)
        sys.exit(0)
emit('unexpected:' + repr(argv))
sys.exit(2)")

(defn- resolved-test-bb! [fx]
  (let [candidate (:bb fx)
        direct (file candidate)]
    (or (when (and (.isFile direct) (.canExecute direct))
          (.getCanonicalPath direct))
        (some (fn [directory]
                (let [p (file directory candidate)]
                  (when (and (.isFile p) (.canExecute p))
                    (.getCanonicalPath p))))
              (str/split (or (System/getenv "PATH") "")
                         (re-pattern (java.util.regex.Pattern/quote
                                       java.io.File/pathSeparator))))
        (throw (ex-info "Cannot locate Babashka for prepared Shard tests"
                        {:command candidate})))))

(defn- prepared-job [id gate target]
  (assoc (job id ["bb" "script/gesso_test.clj"
                  (if (= :jvm gate) "jvm:namespace:prepared" "gate:prepared")
                  target])
         :gate gate
         :unit (if (= :jvm gate) {:type :namespace} {:type :gate})))

(defn- prepared-gesso-project! [fx inventory-by-scope]
  (let [root (:project fx)]
    (.mkdirs (file root "script"))
    (spit (file root "script" "gesso_test.clj") ";; simulated Gesso v1088 runner\n")
    (spit (file root ".gitignore") "/.ygg/\n/.ygg.lock\n")
    (doseq [[scope jobs] inventory-by-scope]
      (spit (file root (str "inventory-" (str/replace scope ":" "_") ".edn"))
            (pr-str {:jobs jobs})))
    (run-git! fx "init" "-q")
    (run-git! fx "add" ".")
    (run-git! fx "-c" "user.name=ShardTest" "-c"
              "user.email=shard@example.invalid" "commit" "-qm" "fixture")
    root))

(defn- prepared-shims! [fx]
  (let [ygg (file (:bin fx) "ygg")
        bb (file (:bin fx) "bb")
        events (file (:base fx) "prepared-events.log")
        actual-bb (resolved-test-bb! fx)]
    (spit ygg fake-ygg)
    (is (.setExecutable ygg true))
    (spit bb prepared-bb-shim)
    (is (.setExecutable bb true))
    (spit events "")
    {:events events
     :env {"PATH" (str (.getAbsolutePath (:bin fx)) java.io.File/pathSeparator
                        (System/getenv "PATH"))
           "SHARD_TEST_EXECUTABLE" (:shard fx)
           "SHARD_TEST_REAL_BB" actual-bb
           "SHARD_TEST_EVENTS" (.getAbsolutePath events)}}))

(defn- prepared-run! [fx {:keys [env]} scope extra-env]
  (exec! (:project fx)
         (into [(:bb fx) (:shard fx) "run" "--workers" "2"]
               (when scope ["--scope" scope]))
         (merge env extra-env) 45000))

(defn- event-lines [{:keys [events]}]
  (->> (str/split-lines (slurp events))
       (remove str/blank?) vec))

(defn- prepared-run-dir [fx]
  (file (:project fx) ".ygg" "runs" "run-fixed-mock-run"))

(deftest scoped-preflight-is-once-and-overlaps-inventory-preparation
  (doseq [[scope jobs]
          [["jvm" [(prepared-job "jvm-a" :jvm "gesso.sample-a-test")
                   (prepared-job "jvm-b" :jvm "gesso.sample-b-test")]]
           ;; Quick is an ordinary prepared Gesso scope: only its nine pinned
           ;; JVM namespace jobs are eligible, never the entire JVM corpus.
           ["quick" [(prepared-job "quick-semantics" :jvm "gesso.choreo.semantics-test")
                     (prepared-job "quick-command" :jvm "gesso.model.command-test")]]
           ["node:browser" [(prepared-job "node-browser" :node:browser "node:browser")]]]]
    (with-fixture
      (fn [fx]
        (testing scope
          (prepared-gesso-project! fx {scope jobs})
          (let [shims (prepared-shims! fx)
                result (prepared-run! fx shims scope {})
                events (event-lines shims)
                source-file (file (prepared-run-dir fx) "source.edn")
                expected-head (str/trim (:out (exec! (:project fx)
                                                  ["git" "rev-parse" "HEAD"] {})))]
            (is (= 0 (:exit result)) (:out result))
            (is (= 1 (count (filter #{"preflight:start"} events))) events)
            (is (= 1 (count (filter #{"preflight:passed"} events))) events)
            (is (= 1 (count (filter #{(str "inventory:start:" scope)} events))) events)
            (is (= 1 (count (filter #{(str "inventory:passed:" scope)} events))) events)
            (is (< (.indexOf events "preflight:start")
                   (.indexOf events (str "inventory:passed:" scope)))
                (pr-str events))
            (is (< (.indexOf events (str "inventory:start:" scope))
                   (.indexOf events "preflight:passed"))
                (pr-str events))
            (is (= (set (map #(str "job:passed:" (last (:command %))) jobs))
                   (set (filter #(str/starts-with? % "job:passed:") events))))
            (is (not-any? #(str/starts-with? % "job:unbound:") events))
            (is (= (count jobs) (count (results (assoc fx :run (prepared-run-dir fx))))))
            (is (exists? source-file))
            (when (exists? source-file)
              (let [source (edn/read-string (slurp source-file))]
                (is (= scope (:scope source)))
                (is (= expected-head (:git-head source)))
                (is (= :passed (get-in source [:preflight :status])))
                (is (= expected-head (get-in source [:preflight :git-head])))))
            (is (not (exists? (file (:project fx) ".ygg" "fake-workers")))
                "Successful run must clean fake clones")))))))

(deftest default-gesso-run-selects-all-with-one-preflight
  (with-fixture
    (fn [fx]
      (prepared-gesso-project! fx {"all" [(prepared-job "themes" :themes "themes")]})
      (let [shims (prepared-shims! fx)
            result (prepared-run! fx shims nil {})
            events (event-lines shims)
            source (file (prepared-run-dir fx) "source.edn")]
        (is (= 0 (:exit result)) (:out result))
        (is (= 1 (count (filter #{"preflight:start"} events))) events)
        (is (= 1 (count (filter #{"inventory:start:all"} events))) events)
        (is (some #{"job:passed:themes"} events))
        (is (= "all" (:scope (edn/read-string (slurp source)))))))))

(deftest failed-preflight-even-with-forged-caller-binding-launches-no-jobs
  (with-fixture
    (fn [fx]
      (prepared-gesso-project! fx {"jvm" [(prepared-job "jvm-a" :jvm "gesso.sample-a-test")]})
      (let [shims (prepared-shims! fx)
            result (prepared-run! fx shims "jvm"
                                 {"SHARD_TEST_PREFLIGHT_FAILURE" "1"
                                  "GESSO_SHARD_PREFLIGHT_COMMIT" "forged"})
            events (event-lines shims)]
        (is (not= 0 (:exit result)) (:out result))
        (is (str/includes? (:out result) "Repository integrity failed"))
        (is (= 1 (count (filter #{"preflight:start"} events))) events)
        (is (some #{"preflight:failed"} events))
        (is (= 1 (count (filter #{"inventory:start:jvm"} events))) events)
        (is (not-any? #(str/starts-with? % "job:") events) (pr-str events))
        (is (not (exists? (file (:project fx) ".ygg" "fake-workers"))))
        (is (not (exists? (file (prepared-run-dir fx) "jobs.edn"))))))))

(deftest invalid-prepared-inventory-refuses-clones-after-one-preflight
  (with-fixture
    (fn [fx]
      (prepared-gesso-project!
        fx {"jvm" [(assoc (prepared-job "invalid" :integrity "integrity")
                           :command ["bash" "-c" "true"])]})
      (let [shims (prepared-shims! fx)
            result (prepared-run! fx shims "jvm" {})
            events (event-lines shims)]
        (is (not= 0 (:exit result)) (:out result))
        (is (str/includes? (:out result) "Scoped inventory preparation failed")
            (:out result))
        (is (= 1 (count (filter #{"preflight:start"} events))) events)
        (is (= 1 (count (filter #{"preflight:passed"} events))) events)
        (is (= 1 (count (filter #{"inventory:start:jvm"} events))) events)
        (is (not-any? #(str/starts-with? % "job:") events))
        (is (not (exists? (file (:project fx) ".ygg" "fake-workers"))))
        (is (not (exists? (file (prepared-run-dir fx) "jobs.edn"))))))))

(deftest invalid-gesso-scope-is-rejected-before-preflight
  (with-fixture
    (fn [fx]
      (prepared-gesso-project! fx {"all" [(prepared-job "themes" :themes "themes")]})
      (let [shims (prepared-shims! fx)
            result (prepared-run! fx shims "unrecognized" {})
            events (event-lines shims)]
        (is (not= 0 (:exit result)))
        (is (str/includes? (:out result) "Unsupported Gesso test scope"))
        (is (empty? events) events)
        (is (not (exists? (file (:project fx) ".ygg" "fake-workers"))))))))

(deftest prepared-job-failure-is-reported-without-skipping-preflight
  (with-fixture
    (fn [fx]
      (prepared-gesso-project! fx {"jvm" [(prepared-job "failing" :jvm "gesso.sample-a-test")]})
      (let [shims (prepared-shims! fx)
            result (prepared-run! fx shims "jvm" {"SHARD_TEST_JOB_FAILURE" "1"})
            events (event-lines shims)]
        (is (= 1 (:exit result)) (:out result))
        (is (= 1 (count (filter #{"preflight:start"} events))))
        (is (some #{"job:failed:gesso.sample-a-test"} events))
        (is (not-any? #(str/starts-with? % "job:unbound:") events))
        (is (= :failed (:status (edn/read-string
                               (slurp (file (prepared-run-dir fx) "results" "failing.edn"))))))
        (is (not (exists? (file (:project fx) ".ygg" "fake-workers"))))))))

;; v1093: Exercise the actual run supervisor for selected inventories through
;; disposable Git clones. Gesso and ZFS alone are simulated; immutable basket,
;; claiming, dependency resolution, worker subprocesses, reports and cleanup
;; remain the real Shard implementation.
(defn- scoped-run-data [fx]
  (let [run (prepared-run-dir fx)
        output (exec! (:project fx)
                      [(:bb fx) (:shard fx) "report" (str run) "--edn"] {} 12000)]
    {:run run
     :report-exit (:exit output)
     :report (when (not (str/blank? (:out output)))
               (try (edn/read-string (:out output)) (catch Exception _ nil)))
     :manifest (edn/read-string (slurp (file run "jobs.edn")))
     :source (edn/read-string (slurp (file run "source.edn")))
     :results (results (assoc fx :run run))}))

(defn- assert-scoped-completion! [fx shims jobs expected]
  (let [{:keys [run report manifest source results report-exit] :as d}
        (scoped-run-data fx)
        events (event-lines shims)
        ids (set (map :id jobs))]
    (is (= expected (:overall report)) (pr-str report))
    (is (= (count jobs) (:total report)))
    (is (= (count jobs) (:completed report)))
    (is (= ids (set (map :id (:jobs manifest)))))
    (is (= ids (set (map :id (vals results)))))
    (is (= ids (set (map #(.getName %)
                         (or (.listFiles (file run "claims")) [])))))
    (is (= (:inventory-sha256 manifest) (:inventory-sha256 report)))
    (is (= (:inventory-sha256 manifest) (:inventory-sha256 source)))
    (is (= :passed (get-in source [:preflight :status])))
    (is (= 1 (count (filter #{"preflight:start"} events))))
    (is (= 1 (count (filter #{"preflight:passed"} events))))
    (is (not-any? #(str/starts-with? % "job:unbound:") events))
    (is (not (exists? (file (:project fx) ".ygg" "fake-workers")))
        "Complete run must clean its clones")
    (is (empty? (or (.listFiles (file (:project fx) ".ygg" "workers")) [])))
    (is (= (if (= expected :pass) 0 1) report-exit))
    d))

(deftest scoped-full-suite-respects-cross-runtime-dependencies-and-cleans
  (with-fixture
    (fn [fx]
      (let [jobs [(prepared-job "jvm-a" :jvm "gesso.sample-a-test")
                  (prepared-job "jvm-b" :jvm "gesso.sample-b-test")
                  (assoc (prepared-job "node-browser" :node:browser "node:browser")
                         :runtime :node :depends-on ["jvm-a"])
                  (assoc (prepared-job "themes" :themes "themes")
                         :depends-on ["node-browser"])]]
        (prepared-gesso-project! fx {"all" jobs})
        (let [shims (prepared-shims! fx)
              response (prepared-run! fx shims "all" {})
              {:keys [manifest source report]} (assert-scoped-completion! fx shims jobs :pass)
              events (event-lines shims)]
          (is (= 0 (:exit response)) (:out response))
          (is (= "all" (:scope source)))
          (is (= #{:jvm :node} (set (map :runtime (:jobs manifest)))))
          (is (= 4 (get-in report [:counts :passed])))
          (is (every? #(exists? (file (prepared-run-dir fx) "logs"
                                     (str (:id %) ".log"))) jobs))
          (is (exists? (file (prepared-run-dir fx) "worker-1.log")))
          (is (exists? (file (prepared-run-dir fx) "worker-2.log")))
          (is (< (.indexOf events "preflight:passed")
                 (.indexOf events "job:started:gesso.sample-a-test")))
          (is (< (.indexOf events "job:passed:gesso.sample-a-test")
                 (.indexOf events "job:started:node:browser"))
              "Dependent Node gate must wait for JVM parent")
          (is (< (.indexOf events "job:passed:node:browser")
                 (.indexOf events "job:started:themes"))
              "Themes must wait for the cross-runtime dependency"))))))

(deftest scoped-jvm-run-does-not-admit-unselected-gates
  (with-fixture
    (fn [fx]
      (let [jvm (mapv (fn [n] (prepared-job (str "jvm-" n) :jvm
                                            (str "gesso.namespace-" n "-test"))) (range 5))
            others [(prepared-job "themes" :themes "themes")
                    (prepared-job "browser" :browser "browser")]]
        (prepared-gesso-project! fx {"jvm" jvm "all" (into jvm others)})
        (let [shims (prepared-shims! fx)
              response (prepared-run! fx shims "jvm" {})
              {:keys [source report]} (assert-scoped-completion! fx shims jvm :pass)
              events (event-lines shims)]
          (is (= 0 (:exit response)) (:out response))
          (is (= "jvm" (:scope source)))
          (is (= 5 (get-in report [:counts :passed])))
          (is (= 1 (count (filter #{"inventory:start:jvm"} events))))
          (is (not-any? #(or (str/includes? % "themes")
                             (str/includes? % "browser")) events)))))))

(deftest scoped-single-browser-gate-does-not-schedule-extra-build
  (with-fixture
    (fn [fx]
      (let [only [(prepared-job "integration" :browser:integration "browser:integration")]
            extra [(prepared-job "advanced" :advanced "advanced")]]
        (prepared-gesso-project! fx {"browser:integration" only "all" (into extra only)})
        (let [shims (prepared-shims! fx)
              response (prepared-run! fx shims "browser:integration" {})
              {:keys [source manifest]} (assert-scoped-completion! fx shims only :pass)
              events (event-lines shims)]
          (is (= 0 (:exit response)) (:out response))
          (is (= "browser:integration" (:scope source)))
          (is (= ["integration"] (mapv :id (:jobs manifest))))
          (is (some #{"job:passed:browser:integration"} events))
          (is (not-any? #{"job:started:advanced"} events)))))))

(deftest scoped-full-suite-accounts-for-blocked-gates-and-cleans
  (with-fixture
    (fn [fx]
      (let [jobs [(prepared-job "independent" :jvm "gesso.independent-test")
                  (assoc (prepared-job "failing" :node:browser "node:browser")
                         :runtime :node)
                  (assoc (prepared-job "dependent" :themes "themes")
                         :depends-on ["failing"])]]
        (prepared-gesso-project! fx {"all" jobs})
        (let [shims (prepared-shims! fx)
              response (prepared-run! fx shims "all"
                                      {"SHARD_TEST_FAIL_TARGET" "node:browser"})
              {:keys [results report]} (assert-scoped-completion! fx shims jobs :fail)
              events (event-lines shims)]
          (is (= 1 (:exit response)) (:out response))
          (is (= :passed (get-in results ["independent.edn" :status])))
          (is (= :failed (get-in results ["failing.edn" :status])))
          (is (= :blocked (get-in results ["dependent.edn" :status])))
          (is (= ["failing"] (get-in results ["dependent.edn" :blocked-by])))
          (is (= 1 (get-in report [:counts :failed])))
          (is (= 1 (get-in report [:counts :blocked])))
          (is (some #{"job:failed:node:browser"} events))
          (is (not-any? #{"job:started:themes"} events))
          (is (str/includes? (:out response) "SHARD CLEANED")
              "Terminal failures must not prevent safe cleanup"))))))

;; JVM timing reporting is advisory: it must never alter result validity,
;; the overall exit status, or the historical schedule's input requirements.
;; These fixtures exercise the *real* Shard report command and job logs.
(defn- timing-record [ns-name wall launch testing shutdown]
  ;; Array-map deliberately prints the required prefix first: Shard accepts
  ;; only standalone EDN records, not arbitrary fragments in ordinary output.
  (pr-str (array-map
            :gesso/jvm-timing 1
            :namespace ns-name
            :wall-ms wall
            :launch-to-testing-ms launch
            :testing-to-summary-ms testing
            :summary-to-exit-ms shutdown
            :method :stdout-milestones)))

(defn- output-command [lines exit-code]
  ["bash" "-c"
   (str "cat <<'SHARD_TIMING_FIXTURE_EOF'\n"
        (str/join "\n" lines)
        "\nSHARD_TIMING_FIXTURE_EOF\nexit " exit-code "\n")])

(defn- timed-namespace-job
  ([id ns-name lines] (timed-namespace-job id ns-name lines 0))
  ([id ns-name lines exit-code]
   (assoc (job id (output-command lines exit-code))
          :gate :jvm
          :unit {:type :gesso-jvm-namespace :name ns-name})))

(defn- timing-report! [fx]
  (let [r (report fx)]
    (is (map? (:edn r)) (:out r))
    r))

(deftest timing-summary-aggregates-only-passed-jvm-namespaces
  (with-fixture
    (fn [fx]
      (enumerate! fx
                  [(timed-namespace-job
                     "a" "gesso.a-test"
                     ["unrelated output"
                      (timing-record "gesso.a-test" 101 70 20 10)])
                   (timed-namespace-job
                     "b" "gesso.b-test"
                     [(timing-record "gesso.b-test" 202 100 80 21)])
                   (timed-namespace-job "c" "gesso.c-test" ["ordinary test output"])
                   (timed-namespace-job
                     "d" "gesso.d-test"
                     [(timing-record "gesso.other-test" 400 200 100 100)])
                   (timed-namespace-job
                     "e-failed" "gesso.e-test"
                     [(timing-record "gesso.e-test" 900 700 100 100)] 9)
                   (assoc (job "f-other-gate"
                               (output-command
                                 [(timing-record "gesso.f-test" 800 600 100 100)] 0))
                          :gate :browser
                          :unit {:type :gesso-gate :name "browser"})])
      (is (= 0 (:exit (worker fx))))
      (let [{:keys [exit edn]} (timing-report! fx)
            t (:jvm-timing edn)]
        (is (= 1 exit) "A failed job must still make the report fail")
        (is (= :fail (:overall edn)))
        (is (= 6 (:total edn)))
        (is (= 5 (get-in edn [:counts :passed])))
        (is (= 1 (get-in edn [:counts :failed])))
        (is (= 4 (:eligible t)) "Exclude both failed and unrelated jobs")
        (is (= 2 (:measured t)))
        (is (= ["c"] (:missing t)))
        (is (= ["d"] (:invalid t)))
        (is (= {:wall-ms 303
                :launch-to-testing-ms 170
                :testing-to-summary-ms 100
                :summary-to-exit-ms 31}
               (:totals-ms t)))
        (is (= ["b" "a"] (mapv :id (:slowest t))))
        (is (= ["gesso.b-test" "gesso.a-test"]
               (mapv :namespace (:slowest t))))
        (is (every? #(not (contains? (set (map :id (:slowest t))) %))
                    ["c" "d" "e-failed" "f-other-gate"]))))))

(deftest timing-summary-rejects-corrupt-duplicate-and-untrusted-evidence
  (with-fixture
    (fn [fx]
      (let [good-ns "gesso.sample-test"
            valid (timing-record good-ns 30 10 10 10)
            entries
            [["duplicate" [valid valid]]
             ["bad-edn" ["{:gesso/jvm-timing ?broken"]]
             ["negative" [(timing-record good-ns 30 -1 20 10)]]
             ["inconsistent" [(timing-record good-ns 30 10 10 5)]]
             ["wrong-method" [(str/replace valid ":stdout-milestones"
                                                    ":unsupported")]]
             ["extra-field" [(str/replace valid "}" ", :surprise true}")]]
             ["overlong" [(str valid (apply str (repeat 2050 "x")))]]
             ["non-record" [(str "prefix " valid)]]]]
        (enumerate! fx
                    (mapv (fn [[id lines]]
                            (timed-namespace-job id good-ns lines))
                          entries))
        (is (= 0 (:exit (worker fx))))
        (let [{:keys [exit edn]} (timing-report! fx)
              t (:jvm-timing edn)]
          (is (= 0 exit) "Invalid advisory evidence cannot fail passing jobs")
          (is (= :pass (:overall edn)))
          (is (= 8 (:eligible t)))
          (is (zero? (:measured t)))
          (is (= ["non-record"] (:missing t)))
          (is (= (set (map first (remove #(= "non-record" (first %)) entries)))
                 (set (:invalid t))))
          (is (zero? (get-in t [:totals-ms :wall-ms])))
          (is (empty? (:slowest t))))))))

(deftest timing-summary-orders-top-ten-by-wall-time-then-job-id
  (with-fixture
    (fn [fx]
      (let [values {"j00" 40, "j01" 500, "j02" 15, "j03" 300
                    "j04" 90, "j05" 600, "j06" 1, "j07" 300
                    "j08" 100, "j09" 5, "j10" 700, "j11" 400
                    "j12" 10}
            expected (->> values
                          (sort-by (fn [[id wall]] [(- wall) id]))
                          (take 10) (mapv first))]
        (enumerate! fx
                    (mapv (fn [[id wall]]
                            (timed-namespace-job
                              id (str "gesso." id "-test")
                              [(timing-record (str "gesso." id "-test")
                                              wall wall 0 0)]))
                          values))
        (is (= 0 (:exit (worker fx))))
        (let [{:keys [exit edn]} (timing-report! fx)
              t (:jvm-timing edn)
              human (invoke fx "report" (str (:run fx)))]
          (is (zero? exit))
          (is (= :pass (:overall edn)))
          (is (= 13 (:eligible t) (:measured t)))
          (is (empty? (:missing t)))
          (is (empty? (:invalid t)))
          (is (= (reduce + (vals values))
                 (get-in t [:totals-ms :wall-ms])))
          (is (= expected (mapv :id (:slowest t))))
          (is (= 10 (count (:slowest t))))
          (is (= ["j03" "j07"]
                 (->> (:slowest t) (filter #(= 300 (:wall-ms %)))
                      (mapv :id))))
          (is (zero? (:exit human)))
          (is (str/includes? (:out human) "JVM timing"))
          (is (str/includes? (:out human) "13 / 13 measured"))
          (is (= 5 (count (re-seq #"Slow JVM:" (:out human)))))
          (is (str/includes? (:out human) "j10"))
          (is (not (str/includes? (:out human) "Slow JVM: j02 "))))))))

(deftest timing-summary-does-not-reinterpret-incomplete-runs
  (with-fixture
    (fn [fx]
      (enumerate! fx
                  [(timed-namespace-job
                     "a-passed" "gesso.a-test"
                     [(timing-record "gesso.a-test" 23 10 10 3)])
                   (timed-namespace-job
                     "b-unfinished" "gesso.b-test"
                     [(timing-record "gesso.b-test" 100 50 40 10)])])
      (is (.mkdir (file (:run fx) "claims" "b-unfinished")))
      (is (= 0 (:exit (worker fx))))
      (let [{:keys [exit edn]} (timing-report! fx)
            t (:jvm-timing edn)]
        (is (= 1 exit))
        (is (= :incomplete (:overall edn)))
        (is (= 1 (:completed edn)))
        (is (= 1 (get-in edn [:counts :claimed-without-result])))
        (is (= 1 (:eligible t) (:measured t)))
        (is (= 23 (get-in t [:totals-ms :wall-ms])))
        (is (= ["a-passed"] (mapv :id (:slowest t))))))))

(deftest worker-logs-claim-loop-lifetime-and-reports-no-false-idle-tail
  (with-fixture
    (fn [fx]
      (enumerate! fx [(job "one" ["bash" "-c" "printf success"])])
      (let [r (worker fx)]
        (is (= 0 (:exit r)) (:out r))
        (is (re-find #"(?m)^SHARD WORKER LOOP START [0-9a-f-]{36} 20\d\d-" (:out r)))
        (is (re-find #"(?m)^SHARD WORKER LOOP END [0-9a-f-]{36} 20\d\d-" (:out r))))
      (let [human (invoke fx "report" (str (:run fx)))]
        (is (= 0 (:exit human)) (:out human))
        (is (str/includes? (:out human) "SHARD processes"))
        (is (not (str/includes? (:out human) "tail = to run end")))
        (is (not (str/includes? (:out human) "idle tail")))))))

(deftest timing-reporting-is-deterministic-and-read-only
  (with-fixture
    (fn [fx]
      (enumerate! fx [(timed-namespace-job
                        "one" "gesso.one-test"
                        [(timing-record "gesso.one-test" 17 5 10 2)])])
      (is (= 0 (:exit (worker fx))))
      (let [before (slurp (file (:run fx) "results" "one.edn"))
            first (timing-report! fx)
            second (timing-report! fx)]
        (is (= 0 (:exit first) (:exit second)))
        (is (= (:edn first) (:edn second)))
        (is (= before (slurp (file (:run fx) "results" "one.edn"))))
        (is (= :pass (get-in first [:edn :overall])))
        (is (= 1 (get-in first [:edn :jvm-timing :measured])))))))

;; v1102: Bubblewrap is a mandatory execution boundary, not an optional
;; optimization. A test-only unshare shim can exercise *real* Linux net/PID
;; namespace separation when native bwrap is absent; only a native bwrap
;; installation can certify the read-only host mount view.
(defn- sandbox-script! [fx name content]
  (let [path (file (:bin fx) name)]
    (spit path content)
    (is (.setExecutable path true))
    (.getAbsolutePath path)))

(defn- sandbox-bin-env [fx]
  {"PATH" (str (.getAbsolutePath (:bin fx)) java.io.File/pathSeparator
               (System/getenv "PATH"))})

(def ^:private fake-bwrap-without-namespaces
  "#!/bin/sh\n# Mimic argument handling but refuse no namespace flags: the real\n# Shard sandbox-probe must reject an unsandboxed subprocess.\nwhile [ \"$#\" -gt 0 ]; do\n  if [ \"$1\" = '--' ]; then shift; exec \"$@\"; fi\n  shift\ndone\nexit 98\n")

(deftest sandbox-worker-refuses-missing-or-noop-bubblewrap-before-claim
  (doseq [kind [:missing :noop]]
    (with-fixture
      (fn [fx]
        (enumerate! fx [(job "untouched" ["bash" "-c" "touch UNSANDBOXED"])])
        (if (= kind :noop)
          (sandbox-script! fx "bwrap" fake-bwrap-without-namespaces)
          (Files/deleteIfExists (.toPath (file (:bin fx) "bwrap"))))
        (let [path (.getAbsolutePath (:bin fx))
              outcome (exec! (:project fx)
                             [(resolved-test-bb! fx) (:shard fx) "worker"
                              (str (:run fx)) (str (:workspace fx)) "jvm" "100"]
                             {"PATH" path} 18000)]
          (is (= 2 (:exit outcome)) (str kind " " (:out outcome)))
          (is (re-find #"(?i)(bubblewrap|sandbox)" (:out outcome)) (:out outcome))
          (is (empty? (or (.listFiles (file (:run fx) "claims")) [])))
          (is (empty? (or (.listFiles (file (:run fx) "results")) [])))
          (is (not (exists? (file (:workspace fx) "UNSANDBOXED")))))))))

(deftest sandbox-supervisor-refuses-noop-bubblewrap-before-clone-creation
  (with-fixture
    (fn [fx]
      (git-project! fx [(job "must-not-start"
                             ["bash" "-c" "touch UNSANDBOXED"])])
      (let [env (ygg-shim! fx)
            _ (sandbox-script! fx "bwrap" fake-bwrap-without-namespaces)
            outcome (exec! (:project fx)
                           [(:bb fx) (:shard fx) "run" "--workers" "2"
                            "--inventory" (:bb fx) "inventory.clj"]
                           env 30000)]
        (is (= 2 (:exit outcome)) (:out outcome))
        (is (str/includes? (:out outcome) "refusing unsandboxed jobs") (:out outcome))
        (is (not (exists? (file (:project fx) ".ygg" "fake-workers")))
            "Ygg clone creation must not be reached")
        (is (not (exists? (file (:project fx) ".ygg" "runs" "run-fixed-mock-run"))))
        (is (not (exists? (file (:project fx) "UNSANDBOXED"))))))))

(deftest sandbox-arguments-are-required-for-preflight-and-every-claimed-job
  (with-fixture
    (fn [fx]
      (let [actual (.getAbsolutePath (file (:bin fx) "bwrap-base"))
            audit (file (:base fx) "bwrap-audit.log")]
        ;; Delegate to a separate, already verified namespace-capable launcher;
        ;; instrumenting bwrap in place must never recurse into itself.
        (spit actual scratch-namespace-bwrap-shim)
        (is (.setExecutable (file actual) true))
        (when (is (.canExecute (file actual)))
          (let [escaped (str/replace (.getAbsolutePath audit) "'" "'\\''")
                launcher (str "#!/bin/sh\nprintf '%s\\n' BEGIN \"$@\" END >> '"
                              escaped "'\nexec '"
                              (str/replace actual "'" "'\\''") "' \"$@\"\n")]
            (sandbox-script! fx "bwrap" launcher)
            (enumerate! fx [(job "first" ["bash" "-c" "printf yes > first-out"])
                            (job "second" ["bash" "-c" "printf yes > second-out"])])
            (let [outcome (exec! (:project fx)
                                 [(:bb fx) (:shard fx) "worker" (str (:run fx))
                                  (str (:workspace fx)) "jvm" "100"]
                                 (sandbox-bin-env fx) 60000)
                  data (str/split-lines (slurp audit))
                  starts (count (filter #{"BEGIN"} data))
                  ends (count (filter #{"END"} data))
                  invocations (->> data
                                   (partition-by #{"BEGIN" "END"})
                                   (remove #(#{"BEGIN" "END"} (first %)))
                                   (mapv vec))
                  path (.getCanonicalPath (:workspace fx))]
              (is (= 0 (:exit outcome)) (:out outcome))
              (is (= 3 starts) "One preflight plus one sandbox per job")
              (is (= starts ends))
              (doseq [required ["--unshare-user" "--unshare-pid" "--unshare-net"
                                "--unshare-ipc" "--die-with-parent" "--ro-bind"
                                "--bind" "--proc" "--dev" "--chdir"
                                "/proc" "/dev" path]]
                (is (every? (fn [argv] (some #{required} argv)) invocations)
                    (str "Required argument on every invocation: " required)))
              (is (= 3 (count invocations)))
              (is (= 2 (count (results fx))))
              (is (every? #(= :passed (:status %)) (vals (results fx))))
              (is (exists? (file (:workspace fx) "first-out")))
              (is (exists? (file (:workspace fx) "second-out"))))))))))

(deftest sandbox-really-separates-network-pid-and-mount-namespaces
  (with-fixture
    (fn [fx]
      (enumerate! fx
                  [(job "namespace-view"
                        ["bash" "-c"
                         "readlink /proc/self/ns/net > net.id; readlink /proc/self/ns/pid > pid.id; readlink /proc/self/ns/mnt > mnt.id"])])
      (let [outcome (worker fx)]
        (is (= 0 (:exit outcome)) (:out outcome))
        (is (= :passed (get-in (results fx) ["namespace-view.edn" :status])))
        (doseq [name ["net" "pid" "mnt"]]
          (let [child (str/trim (slurp (file (:workspace fx) (str name ".id"))))
                host (str (Files/readSymbolicLink
                            (.toPath (file "/proc/self/ns" name))))]
            (is (re-matches #"[a-z]+:\[[0-9]+\]" child))
            (is (not= host child)
                (str name " namespace must differ from the parent"))))))))

(deftest sandbox-concurrent-workers-can-hold-identical-localhost-port
  (with-fixture
    (fn [fx]
      (let [other (file (:base fx) "workspace-two")
            _ (.mkdirs other)
            code (str "import pathlib,socket,time,sys\n"
                      "s=socket.socket(); s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)\n"
                      "s.bind(('127.0.0.1',44937)); s.listen(1)\n"
                      "pathlib.Path('port-bound').write_text('yes')\n"
                      "limit=time.monotonic()+13\n"
                      "while not pathlib.Path('port-release').exists():\n"
                      "  if time.monotonic()>limit: sys.exit(97)\n"
                      "  time.sleep(.03)\n")]
        (enumerate! fx [(assoc (job "port-a" ["python3" "-c" code]) :timeout-ms 18000)
                        (assoc (job "port-b" ["python3" "-c" code]) :timeout-ms 18000)])
        (let [start-a (start-cli! fx (:project fx)
                                  [(:bb fx) (:shard fx) "worker" (str (:run fx))
                                   (str (:workspace fx)) "jvm" "300"] {})
              start-b (start-cli! fx (:project fx)
                                  [(:bb fx) (:shard fx) "worker" (str (:run fx))
                                   (str other) "jvm" "300"] {})]
          (try
            (let [a (await-file! (file (:workspace fx) "port-bound") 14000)
                  b (await-file! (file other "port-bound") 14000)]
              (is a "First worker must bind while other worker is running")
              (is b "Second worker must bind the identical port before release")
              (is (and a b) "Both servers must hold port 44937 simultaneously"))
            (finally
              ;; Release both servers even if an assertion fails, preventing
              ;; orphaned jobs and long waits in a failed regression.
              (spit (file (:workspace fx) "port-release") "release")
              (spit (file other "port-release") "release")
              (let [done-a (finish-cli! start-a 24000)
                    done-b (finish-cli! start-b 24000)]
                (is (= 0 (:exit done-a)) (:out done-a))
                (is (= 0 (:exit done-b)) (:out done-b)))))
          (is (= #{"port-a.edn" "port-b.edn"} (set (keys (results fx)))))
          (is (every? #(= :passed (:status %)) (vals (results fx))))
          (is (= :pass (get-in (report fx) [:edn :overall]))))))))

(deftest sandbox-private-environment-refuses-symlink-before-claim
  (with-fixture
    (fn [fx]
      (enumerate! fx [(job "never" ["bash" "-c" "touch UNSANDBOXED"])])
      (let [base (file (:workspace fx) ".ygg")
            redirection (file (:base fx) "outside")]
        (.mkdirs base)
        (.mkdirs redirection)
        (Files/createSymbolicLink
          (.toPath (file base "shard-worker-env"))
          (.toPath redirection) attrs)
        (let [outcome (worker fx)]
          (is (= 2 (:exit outcome)) (:out outcome))
          (is (str/includes? (:out outcome) "Unsafe worker environment directory")
              (:out outcome))
          (is (empty? (or (.listFiles (file (:run fx) "claims")) [])))
          (is (not (exists? (file redirection "never")))))))))

(defn- native-bwrap-path []
  ;; SHARD_TEST_NATIVE_BWRAP permits a supplied executable to be checked
  ;; explicitly, without accidentally accepting our test-only shim.
  (let [override (some-> (System/getenv "SHARD_TEST_NATIVE_BWRAP")
                         str/trim not-empty)
        candidates (if override [override] ["/usr/bin/bwrap" "/bin/bwrap"])]
    (some (fn [candidate]
            (let [f (file candidate)]
              (when (and (.isFile f) (.canExecute f))
                (.getCanonicalPath f))))
          candidates)))

(deftest native-bubblewrap-host-mount-is-readonly-while-workspace-is-writable
  ;; A test-only unshare shim cannot simulate ro-bind. Execute this test ONLY
  ;; against a native bwrap executable; it becomes mandatory automatically
  ;; whenever bwrap is installed in a standard system location.
  (let [native (native-bwrap-path)]
    (if (nil? native)
      (if (= "1" (System/getenv "SHARD_TEST_REQUIRE_BWRAP"))
        (is false "Required native Bubblewrap is unavailable")
        (println "SKIP native Bubblewrap read-only mount test: bwrap not installed"))
      (with-fixture
        (fn [fx]
          (let [outside (file (:base fx) "outside")]
            (.mkdirs outside)
            (enumerate! fx
                        [(job "mount"
                              ["bash" "-c"
                               (str "if printf unsafe > '" (.getAbsolutePath
                                    (file outside "untrusted-write"))
                                    "' 2>/dev/null; then exit 51; fi; "
                                    "printf safe > inside-clone")])])
            (let [outcome (exec! (:project fx)
                                 [(:bb fx) (:shard fx) "worker" (str (:run fx))
                                  (str (:workspace fx)) "jvm" "100"]
                                 {"PATH" (str (.getParent (file native))
                                              java.io.File/pathSeparator
                                              (System/getenv "PATH"))} 30000)]
              (is (= 0 (:exit outcome)) (:out outcome))
              (is (= :passed (get-in (results fx) ["mount.edn" :status])))
              (is (exists? (file (:workspace fx) "inside-clone")))
              (is (not (exists? (file outside "untrusted-write")))))))))))


;; v1103: private-browser localhost and SSE integration. These assets are
;; compressed copies of the pinned WebJar fixtures used by Gesso, licensed
;; under the 0BSD (Zero-Clause BSD) license; see the corresponding
;; LICENSE entries in WebJars htmx.org 2.0.7 and htmx-ext-sse 2.2.4.
;; Keep them local: network namespaces intentionally cannot reach a CDN.
(def ^:private browser-htmx-gz-b64
  (str
    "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"
    "MsjdU4THAAA="
  ))

(def ^:private browser-sse-gz-b64
  (str
    "H4sICGMK82gCA3NzZS5taW4uanMAvVZNj9s2EP0rXh0CMdEKTpAChRgWSDd7KJBtijjoZbEHrjSWCdAjlxztB7z87x3qw9Z67TZF"
    "i94kkkPOvHnzZtJliyWZBlOxvdNuVssVrR/yCpYG4fKBAH3cTLyHJNsaNFTsLEBsawXSLNPOpnSgCS7vAGnRtK4EpVrsL6rE9sQR"
    "CiGrgRZgoaTG+WLijwNqHV4n1/z4edkg8pGbJEuuK036/HAx/vt7vXl+ol+5CVmD3bMT7zPqQ3aKctKOvXh6Io6ctLE5WJL+3lC5"
    "imGWmsOPERS3sGwcXFjQ2G4uLaz5zqSI16Cqc77jFyRwqO0n9iB1QsYtrzBnZyZxR9A8w5eTM3UNrttKXdY/wmcvbNMh7rvjhc/o"
    "cQNFgk0FX2FjdQlVEoQ8vDcvo10qQo+d3Duul+zXb64pwftf+ZakMOxeCHzJCMmMYqy95Qzhfja5mOHaMhyrCwcVLxptfUGuhSDC"
    "zlynKLYcWIfDR+LQbluC37VtIcUsGdORiB533wPWRerpSkesMbsTHTZKYWvt3hv+CdEIjqDse5S1gkOU4zKpv/VHjjTwG2soZQIx"
    "KI1L47JRc2k+uNwC1rSS5s0bpkODnmatctfmJmZwnQrZr5VqWh0ciGXvxigC/5/V+W1TPV40yDRDz4iJrc4drJu73vPPxnPRgUvb"
    "rBTymeEzruCeKz93nLzixOqaOQP7B5d8DPJYDEKetp9YBvkSXhQ7WEfnVCl1rqvqpcchnCbA6uF8cOF/pkDTW3zrH19soIzAyyZn"
    "3C41v7lLGnVJoxGq3FvD3J9n78WZUpExRbIDtyfNf5bvw0ffi4zrs5PNYYOh2R3iXMmDvX+TT3csn8c94hTvKt70KspxwrFsnaAC"
    "9LU3iPfIBae+52xkhnv+Voha7tiPoDkJe+eQ9RQyHJl2vAGxhfR5w+G65nky9/USt14IdLfKAt0ZFpCNQh06Fy1r65QGnlOuq8cF"
    "8etKqaliX3z+srj8JLao8OlpLlFxGazytX5I+w+DKb5+l71996PI3opB0vD1D/O5vDdYNfe5Z2qbNTQtpZPuyfLOwYeIS+hCbDaA"
    "JyI8DO4LH500nz4mfPUKf5qP6kfK5X+04B7H1v3R2nTShbPZQRPmhb0A7LYnS4PoWiAu8bmEDzSKLkTR1Sldw40IqObhGK2dOCh9"
    "5f9C/93Aq67NduExj/2RGsgmkP7jdr0eKjFEko2teVpAdpCNQ5mAoSjoiNaBODJM0Nl02DpwFE46SpO54sp4b7COztLo7NCAZl2r"
    "H4aK2ZKbP+xj4MdZF/jNOB/sRkY/hS6OFSzN5DR6zvH6K/gNH4lpiJUcOdoze9D2BRMmyrRZmlIPwiwnQ9a3blyLi3UeycXqF2s9"
    "UpPggYa5rKDpdHI3GW6+A9SzTmN4PGIQ/gTlpH+tJQsAAA=="
  ))

(defn- write-browser-js! [target compressed]
  (let [decoded (.decode (java.util.Base64/getDecoder) compressed)]
    (with-open [input (java.util.zip.GZIPInputStream.
                       (java.io.ByteArrayInputStream. decoded))]
      (io/copy input (io/file target)))))

(def ^:private private-browser-script
"#!/usr/bin/env python3\n\"\"\"Offline Chrome + HTMX 2.0.7 + SSE 2.2.4 private-loopback fixture.\"\"\"\nimport http.server, pathlib, socketserver, subprocess, sys, time, os, urllib.request\n\nMODE = sys.argv[1]\nPORT = 44948\nROOT = pathlib.Path.cwd()\nHTML = r'''<!DOCTYPE html>\n<html><head><title>private-localhost</title>\n<script src=\"/htmx.js\"></script><script src=\"/sse.js\"></script></head>\n<body>\n<button id=\"request\" hx-get=\"/fragment\" hx-target=\"#fragment\" hx-swap=\"innerHTML\">load</button>\n<div id=\"fragment\">not-loaded</div>\n<div hx-ext=\"sse\" sse-connect=\"/events\"><div id=\"events\" sse-swap=\"tick\">waiting</div></div>\n<script>\nwindow.addEventListener('load', function () { document.getElementById('request').click(); });\nvar poll = setInterval(function () {\n  if (window.htmx && document.getElementById('fragment').textContent.includes('htmx-ok') &&\n      document.getElementById('events').textContent.includes('sse-ok')) {\n    document.documentElement.setAttribute('data-browser-result', 'pass'); clearInterval(poll);\n  }\n}, 60);\n</script>\n</body></html>'''\n\nclass Handler(http.server.BaseHTTPRequestHandler):\n    def log_message(self, *args): pass\n    def do_GET(self):\n        if self.path == '/events':\n            self.send_response(200)\n            self.send_header('Content-Type','text/event-stream')\n            self.send_header('Cache-Control','no-cache')\n            self.end_headers()\n            try:\n                self.wfile.write(b'event: tick\\ndata: <span id=\"received-sse\">sse-ok</span>\\n\\n')\n                self.wfile.flush()\n                time.sleep(.2)\n            except (BrokenPipeError, ConnectionResetError): pass\n            return\n        if self.path == '/': data, ctype = HTML.encode(), 'text/html'\n        elif self.path == '/htmx.js': data, ctype = (ROOT/'htmx.js').read_bytes(), 'application/javascript'\n        elif self.path == '/sse.js': data, ctype = (ROOT/'sse.js').read_bytes(), 'application/javascript'\n        elif self.path == '/fragment': data, ctype = b'<strong id=\"received-fragment\">htmx-ok</strong>', 'text/html'\n        else:\n            self.send_error(404); return\n        self.send_response(200)\n        self.send_header('Content-Type', ctype)\n        self.send_header('Content-Length', str(len(data)))\n        self.end_headers()\n        self.wfile.write(data)\n\nclass Server(socketserver.ThreadingMixIn, http.server.HTTPServer):\n    daemon_threads=True\n    allow_reuse_address=False\n\nserver=Server(('127.0.0.1',PORT),Handler)\nimport threading\nthreading.Thread(target=server.serve_forever,daemon=True).start()\n(ROOT/'http-ready').write_text('ready')\ntry:\n    limit=time.monotonic()+22\n    while not (ROOT/'http-go').exists():\n        if time.monotonic()>limit: raise TimeoutError('barrier not released')\n        time.sleep(.04)\n    base='http://127.0.0.1:%s'%PORT\n    if MODE=='transport':\n        for endpoint,expected in [('/',b'hx-get'),('/htmx.js',b'htmx'),('/sse.js',b'htmx'),('/fragment',b'htmx-ok'),('/events',b'sse-ok')]:\n            with urllib.request.urlopen(base+endpoint,timeout=5) as r:\n                result=r.read(100000)\n                assert expected in result, (endpoint,result[:200])\n        (ROOT/'http-verified').write_text('transport-ok')\n    elif MODE=='browser':\n        chrome=os.getenv('SHARD_TEST_CHROMIUM','chromium')\n        args=[chrome,'--headless=new','--no-sandbox','--disable-gpu','--disable-dev-shm-usage',\n              '--no-first-run','--no-default-browser-check','--disable-background-networking',\n              '--disable-features=MediaRouter','--user-data-dir='+str(ROOT/'chrome-profile'),\n              '--virtual-time-budget=7000','--dump-dom',base+'/']\n        completed=subprocess.run(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=22)\n        dom=completed.stdout.decode('utf-8','replace')\n        if completed.returncode != 0 or 'data-browser-result=\"pass\"' not in dom:\n            print('CHROMIUM FAILED',completed.returncode,dom[-600:],completed.stderr.decode('utf-8','replace')[-900:],flush=True)\n            raise RuntimeError('HTMX swap and SSE browser update not observed')\n        (ROOT/'http-verified').write_text('browser-htmx-sse-ok')\n    else: raise ValueError('unsupported mode: '+MODE)\n    print('SHARD HTMX SSE OK',MODE,flush=True)\nfinally:\n    server.shutdown(); server.server_close()\n")

(defn- browser-fixture-files! [workspace]
  (spit (file workspace "private-browser-fixture.py") private-browser-script)
  (write-browser-js! (file workspace "htmx.js") browser-htmx-gz-b64)
  (write-browser-js! (file workspace "sse.js") browser-sse-gz-b64))

(defn- browser-integration-two-workers! [fx mode]
  (let [other (file (:base fx) "workspace-browser-two")
        _ (.mkdirs other)
        workspaces [(:workspace fx) other]
        _ (doseq [workspace workspaces] (browser-fixture-files! workspace))
        jobs [(assoc (job "browser-a" ["python3" "private-browser-fixture.py" mode])
                     :timeout-ms 42000)
              (assoc (job "browser-b" ["python3" "private-browser-fixture.py" mode])
                     :timeout-ms 42000)]]
    (enumerate! fx jobs)
    (let [started (mapv (fn [workspace]
                          (start-cli! fx (:project fx)
                                      [(:bb fx) (:shard fx) "worker"
                                       (str (:run fx)) (str workspace) "jvm" "200"] {}))
                        workspaces)]
      (try
        (let [ready (mapv #(await-file! (file % "http-ready") 16000) workspaces)]
          (is (every? true? ready)
              (str "Both namespaced servers must bind TCP port 44948 simultaneously: " ready))
          (when (every? true? ready)
            (doseq [workspace workspaces]
              (spit (file workspace "http-go") "go"))))
        (finally
          ;; Always release both servers so test failure cannot strand workers.
          (doseq [workspace workspaces]
            (spit (file workspace "http-go") "go"))
          (doseq [started-worker started]
            (let [done (finish-cli! started-worker 48000)]
              (is (= 0 (:exit done)) (:out done))))))
      (let [outcomes (results fx)]
        (is (= #{"browser-a.edn" "browser-b.edn"} (set (keys outcomes))))
        (is (every? #(= :passed (:status %)) (vals outcomes)) (pr-str outcomes))
        (is (every? #(exists? (file % "http-verified")) workspaces))
        (doseq [workspace workspaces]
          (when (exists? (file workspace "http-verified"))
            (is (= (if (= mode "browser") "browser-htmx-sse-ok" "transport-ok")
                   (slurp (file workspace "http-verified"))))))
        (is (= :pass (get-in (report fx) [:edn :overall])))))))

(deftest sandbox-private-localhost-simultaneous-http-htmx-and-sse-transport
  (with-fixture
    (fn [fx]
      (browser-integration-two-workers! fx "transport"))))

;; v1105: real Gesso Playwright is the authoritative browser integration gate.
;; The v1103 standalone Chromium fixture only probes the transport layer.
;; This deliberately opt-in, *native* Bubblewrap test checks Gesso's real
;; advanced build + Playwright Chromium + HTMX/SSE integration twice in parallel.
;; It does not modify the supplied Gesso checkout: each job gets an independent
;; disposable Git clone, with matching preflight-admitted HEAD and an independent
;; private net/PID/mount namespace. The Gesso checkout must have all requisite
;; Maven/Git dependencies already cached: a worker has no external network.
;;
;; Run from Ygg/Shard with:
;;   SHARD_TEST_GESSO_ROOT=/absolute/path/to/gesso \
;;   SHARD_TEST_REQUIRE_PLAYWRIGHT=1 bb test
;; Without SHARD_TEST_GESSO_ROOT this test is explicitly skipped. With the
;; variable set any missing native bwrap, failing Playwright/Chromium, failure
;; to create clones, or incomplete job MUST fail; no shim or --dump-dom fallback.

(defn- checked-test-command! [root args env max-ms]
  (let [r (exec! root args env max-ms)]
    (when-not (= 0 (:exit r))
      (throw (ex-info (str "Command failed: " (pr-str args) "\n" (:out r))
                      {:command args :exit (:exit r)})))
    r))

(defn- clone-gesso-for-playwright! [fx src dest]
  ;; Use genuine Git clones, not worktrees. That avoids touching the original
  ;; checkout's .git/worktrees, index, compiled resources or local branch.
  (checked-test-command!
    (:project fx)
    ["git" "clone" "--quiet" "--local" "--no-hardlinks" "--no-checkout"
     (.getCanonicalPath (file src)) (.getCanonicalPath (file dest))]
    {} 180000)
  (let [head (str/trim (:out (checked-test-command!
                               src ["git" "rev-parse" "HEAD"] {} 10000)))]
    (checked-test-command! dest ["git" "checkout" "--quiet" "--detach" head]
                           {} 180000)
    (when-not (= head (str/trim (:out (checked-test-command!
                                      dest ["git" "rev-parse" "HEAD"] {} 10000))))
      (throw (ex-info "Disposable clone HEAD differs from source" {:expected head})))
    head))

(deftest native-bubblewrap-runs-existing-gesso-playwright-in-two-workers
  (let [supplied (some-> (System/getenv "SHARD_TEST_GESSO_ROOT") str/trim not-empty)
        required? (= "1" (System/getenv "SHARD_TEST_REQUIRE_PLAYWRIGHT"))]
    (if-not supplied
      (if required?
        (is false "SHARD_TEST_REQUIRE_PLAYWRIGHT=1 requires SHARD_TEST_GESSO_ROOT")
        (println "SKIP real Gesso Playwright: set SHARD_TEST_GESSO_ROOT to opt in"))
      (with-fixture
        (fn [fx]
          (let [root (.getCanonicalFile (file supplied))
                native (native-bwrap-path)
                ws-a (:workspace fx)
                ws-b (file (:base fx) "gesso-browser-worker-b")
                resolved-bb (resolved-test-bb! fx)]
            (is (.isDirectory root) (str "Gesso checkout not found: " root))
            (is (some? native) "Native /usr/bin/bwrap or /bin/bwrap is required; shims are forbidden")
            (is (.isFile (file root "script" "gesso_test.clj"))
                "Gesso must contain its existing real-browser integration runner")
            (when (and native (.isDirectory root)
                       (.isFile (file root "script" "gesso_test.clj")))
              (let [clean (checked-test-command!
                            root ["git" "status" "--porcelain" "--untracked-files=no"] {} 12000)]
                (when-not (str/blank? (:out clean))
                  (throw (ex-info "Real Gesso Playwright test requires a clean tracked checkout"
                                  {:git-status (:out clean)}))))
              ;; Always use the *real* bwrap, never the namespace-only test shim.
              (Files/createSymbolicLink (.toPath (file (:bin fx) "bwrap"))
                                       (.toPath (file native)) attrs)
              (Files/createSymbolicLink (.toPath (file (:bin fx) "bb"))
                                       (.toPath (file resolved-bb)) attrs)
              (let [head-a (clone-gesso-for-playwright! fx root ws-a)
                    head-b (clone-gesso-for-playwright! fx root ws-b)
                    env {"PATH" (str (.getAbsolutePath (:bin fx))
                                     java.io.File/pathSeparator
                                     (System/getenv "PATH"))
                         "PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD" "1"
                         "GESSO_SHARD_PREFLIGHT_COMMIT" head-a}
                    ;; Gesso's actual preflight is the only authority that may
                    ;; admit these prepared test jobs. Run it exactly once,
                    ;; before either worker is allowed to claim a job.
                    check (checked-test-command!
                            ws-a [resolved-bb "script/gesso_test.clj" "preflight"]
                            env 180000)]
                (when-not (= head-a head-b)
                  (throw (ex-info "Both clones must match preflighted source"
                                  {:first head-a :second head-b})))
                (is (zero? (:exit check)) "Gesso integrity preflight must pass")
                ;; This barrier proves concurrent admission/execution rather
                ;; than merely letting two expensive jobs run sequentially.
                (let [command ["bash" "-c"
                               (str "readlink /proc/self/ns/net > playwright-net-id; "
                                    "readlink /proc/self/ns/pid > playwright-pid-id; "
                                    "readlink /proc/self/ns/mnt > playwright-mnt-id; "
                                    "touch playwright-ready; "
                                    "until test -f playwright-go; do sleep .1; done; "
                                    "exec bb script/gesso_test.clj "
                                    "gate:prepared browser:integration")]
                      jobs [(assoc (job "playwright-a" command)
                                   :gate :browser:integration
                                   :unit {:type :gate}
                                   :timeout-ms 900000)
                            (assoc (job "playwright-b" command)
                                   :gate :browser:integration
                                   :unit {:type :gate}
                                   :timeout-ms 900000)]
                      _ (enumerate! fx jobs)
                      started (mapv (fn [workspace]
                                      (start-cli!
                                        fx (:project fx)
                                        [resolved-bb (:shard fx) "worker"
                                         (str (:run fx)) (str workspace) "jvm" "250"]
                                        env))
                                    [ws-a ws-b])]
                  (let [both-ready? (atom false)]
                    (try
                      (let [ready-a (await-file! (file ws-a "playwright-ready") 45000)
                            ready-b (await-file! (file ws-b "playwright-ready") 45000)]
                        (is ready-a "First real Gesso worker must enter its sandbox")
                        (is ready-b "Second worker must enter its own sandbox concurrently")
                        (when (and ready-a ready-b)
                          (doseq [name ["net" "pid" "mnt"]]
                            (let [a (str/trim (slurp (file ws-a (str "playwright-" name "-id"))))
                                  b (str/trim (slurp (file ws-b (str "playwright-" name "-id"))))]
                              (is (re-matches #"[a-z]+:\[[0-9]+\]" a)
                                  (str "Invalid first " name " namespace"))
                              (is (re-matches #"[a-z]+:\[[0-9]+\]" b)
                                  (str "Invalid second " name " namespace"))
                              (is (not= a b)
                                  (str "Workers must not share the " name " namespace"))))
                          (reset! both-ready? true)))
                      (finally
                        (if @both-ready?
                          (do
                            (spit (file ws-a "playwright-go") "go")
                            (spit (file ws-b "playwright-go") "go")
                            (doseq [started-worker started]
                              (let [done (finish-cli! started-worker 940000)]
                                (is (= 0 (:exit done)) (:out done)))))
                          ;; Do not start two costly real-browser jobs if the
                          ;; sandbox overlap barrier failed.
                          (doseq [started-worker started]
                            (terminate-cli! started-worker))))))
                  (let [outcomes (results fx)
                        summary (report fx)]
                    (is (= #{"playwright-a.edn" "playwright-b.edn"}
                           (set (keys outcomes))))
                    (is (every? #(= :passed (:status %)) (vals outcomes))
                        (pr-str outcomes))
                    (is (= 0 (:exit summary)) (:out summary))
                    (is (= :pass (get-in summary [:edn :overall])))
                    (doseq [id ["playwright-a" "playwright-b"]]
                      (let [log (file (:run fx) "logs" (str id ".log"))]
                        (is (.isFile log) (str "Missing real-browser log " id))
                        (when (.isFile log)
                          (is (str/includes? (slurp log)
                                             "Production runtime / real Chromium integration: PASS")
                              (str "Real Gesso Playwright integration not proven: " id)))))))))))))))


;; v1107 scratch-path admission regression: use the shared v1108
;; namespace launcher, with a real read-only remount for refusal cases.
;; Native Bubblewrap mount policy is checked separately above.

(defn- namespace-scratch-shim! [fx]
  (sandbox-script! fx "bwrap" scratch-namespace-bwrap-shim)
  (let [real-bb (resolved-test-bb! fx)
        link (file (:bin fx) "bb")]
    (when-not (exists? link)
      (Files/createSymbolicLink (.toPath link)
                                (.toPath (file real-bb)) attrs)))
  (sandbox-bin-env fx))

(defn- scratch-worker! [fx env]
  (exec! (:project fx)
         [(:bb fx) (:shard fx) "worker"
          (str (:run fx)) (str (:workspace fx)) "jvm" "100"]
         env 30000))

(defn- assert-no-admitted-scratch-job! [fx result label]
  (is (= 2 (:exit result)) (str label ": " (:out result)))
  (is (str/includes? (:out result) "Browser scratch directory is not writable")
      (str label ": the runtime scratch probe (not namespace setup) must reject it: "
           (:out result)))
  (is (empty? (or (.listFiles (file (:run fx) "claims")) []))
      (str label ": refusal must precede claims"))
  (is (empty? (or (.listFiles (file (:run fx) "results")) []))
      (str label ": refusal cannot publish a result"))
  (is (not (exists? (file (:workspace fx) "scratch-job-ran")))
      (str label ": no job subprocess was executed")))

(deftest sandbox-browser-scratch-probe-accepts-real-writable-paths
  (with-fixture
    (fn [fx]
      (enumerate! fx [(job "scratch-ok" ["python3" "-c"
                                           (str "from pathlib import Path\n"
                                                "import tempfile\n"
                                                "with tempfile.TemporaryDirectory(dir='/tmp') as td, "
                                                "tempfile.TemporaryDirectory(dir='/dev/shm') as sd:\n"
                                                "    a=Path(td)/'probe'; b=Path(sd)/'probe'\n"
                                                "    a.write_text('tmp-ok'); b.write_text('shm-ok')\n"
                                                "    assert a.read_text()=='tmp-ok'\n"
                                                "    assert b.read_text()=='shm-ok'\n"
                                                "Path('scratch-job-ran').write_text('ok')\n")])])
      (let [env (namespace-scratch-shim! fx)
            outcome (scratch-worker! fx env)]
        (is (= 0 (:exit outcome)) (:out outcome))
        (is (= :passed (get-in (results fx) ["scratch-ok.edn" :status])))
        (is (= "ok" (slurp (file (:workspace fx) "scratch-job-ran"))))
        (is (= :pass (get-in (report fx) [:edn :overall])))))))

(deftest sandbox-browser-scratch-readonly-probe-refuses-before-worker-claims
  (doseq [directory ["/tmp" "/dev/shm"]]
    (with-fixture
      (fn [fx]
        (enumerate! fx [(job "scratch-nope" ["bash" "-c" "touch scratch-job-ran"])])
        (let [env (assoc (namespace-scratch-shim! fx)
                         "SHARD_TEST_SCRATCH_READONLY" directory)
              outcome (scratch-worker! fx env)]
          (assert-no-admitted-scratch-job! fx outcome directory)
          ;; An admission failure must not poison this basket. A later
          ;; invocation with genuinely writable scratch can still claim and
          ;; complete the same job exactly once.
          (let [recovered (scratch-worker!
                            fx (dissoc env "SHARD_TEST_SCRATCH_READONLY"))]
            (is (= 0 (:exit recovered)) (:out recovered))
            (is (= :passed (get-in (results fx) ["scratch-nope.edn" :status])))
            (is (exists? (file (:workspace fx) "scratch-job-ran")))
            (is (= 1 (count (results fx))))))))))

(deftest sandbox-browser-scratch-readonly-preflight-refuses-before-clones
  (doseq [directory ["/tmp" "/dev/shm"]]
    (with-fixture
      (fn [fx]
        (git-project! fx [(job "scratch-nope" ["bash" "-c" "touch scratch-job-ran"])])
        (let [env (merge (ygg-shim! fx)
                         (namespace-scratch-shim! fx)
                         {"SHARD_TEST_SCRATCH_READONLY" directory})
              result (exec! (:project fx)
                            [(:bb fx) (:shard fx) "run" "--workers" "2"
                             "--inventory" (:bb fx) "inventory.clj"]
                            env 30000)]
          (is (= 2 (:exit result)) (str directory ": " (:out result)))
          (is (str/includes? (:out result) "Browser scratch directory is not writable")
              (str directory ": the actual scratch probe must reject it: "
                   (:out result)))
          (is (not (exists? (file (:project fx) ".ygg" "fake-workers")))
              (str directory ": preflight must prevent Ygg clone creation"))
          (is (not (exists? (file (:project fx) ".ygg" "runs" "run-fixed-mock-run")))
              (str directory ": no job basket should have been started"))
          (is (not (exists? (file (:project fx) "scratch-job-ran")))))))))

(deftest sandbox-browser-scratch-noop-launcher-remains-fail-closed
  (with-fixture
    (fn [fx]
      (enumerate! fx [(job "scratch-nope" ["bash" "-c" "touch scratch-job-ran"])])
      ;; Writable host scratch must not let a launcher without namespace
      ;; separation pass admission: both properties are mandatory.
      (sandbox-script! fx "bwrap" fake-bwrap-without-namespaces)
      (let [outcome (exec! (:project fx)
                           [(resolved-test-bb! fx) (:shard fx) "worker"
                            (str (:run fx)) (str (:workspace fx)) "jvm" "100"]
                           (sandbox-bin-env fx) 18000)]
        (is (= 2 (:exit outcome)) (:out outcome))
        (is (str/includes? (:out outcome) "refusing unsandboxed jobs")
            (:out outcome))
        (is (empty? (or (.listFiles (file (:run fx) "claims")) [])))
        (is (empty? (or (.listFiles (file (:run fx) "results")) [])))
        (is (not (exists? (file (:workspace fx) "scratch-job-ran"))))))))

;; v1117: These claim-loop tests deliberately inject sessions; v1121
;; separately attempts native production admission in the CLI.  This section exercises the real v1116 Shard claim
;; loop, on-disk inventory/claims/results and two actual JVM processes.  Only
;; the sandbox preflight is replaced by a test-only no-op: the v1114 session
;; launcher cannot prove Bubblewrap/process-group admission.  Those remain
;; separate production acceptance gates; never describe this as sandbox proof.
(defn- persistent-shard-namespace! []
  (let [source (slurp (shard!))
        final-call "(apply -main *command-line-args*)"
        trimmed (str/trimr source)
        n (create-ns (gensym "shard_test_embedded_"))]
    (when-not (str/ends-with? trimmed final-call)
      (throw (ex-info "Shard entry point changed; do not run production -main in fixture" {})))
    (binding [*ns* n]
      (load-string (subs trimmed 0 (- (count trimmed) (count final-call)))))
    (let [worker (ns-resolve n 'worker!)
          preflight (ns-resolve n 'sandbox-preflight!)
          canonical (ns-resolve n 'canonical-edn)
          digest (ns-resolve n 'digest)]
      (when-not (every? some? [worker preflight canonical digest])
        (throw (ex-info "Shard private fixture seam has changed" {})))
      {:worker worker :preflight preflight :canonical canonical :digest digest})))

(defn- persistent-runtime [command]
  {:identity "shard-jvm-test-v1117"
   :capabilities #{}
   :execution :persistent-jvm
   :session-command command})

(defn- persistent-job
  ([id namespace] (persistent-job id namespace [] 15000))
  ([id namespace dependencies timeout-ms]
   {:id id :gate :jvm :runtime :jvm
    :unit {:type :clojure-namespace :name namespace}
    ;; Invalid fallback command deliberately proves no old per-job subprocess
    ;; path can masquerade as persistent execution.
    :command ["/must-not-run-fallback-subprocess"]
    :depends-on dependencies :timeout-ms timeout-ms :requires #{}}))

(defn- enumerate-persistent! [fx runtime jobs]
  (let [cfg (file (:base fx) "persistent.edn")]
    (spit cfg (pr-str {:version 1 :project-root (.getCanonicalPath (:project fx))
                       :runtimes {:jvm runtime} :jobs (vec jobs)}))
    (let [r (invoke fx "enumerate" (str cfg) (str (:run fx)))]
      (is (= 0 (:exit r)) (:out r))
      r)))

(defn- persistent-fixture-ns! [dir namespace body]
  (let [name-path (str (-> namespace
                           (str/replace "." "/")
                           (str/replace "-" "_")) ".clj")
        target (file dir name-path)]
    (.mkdirs (.getParentFile target))
    (spit target (str "(ns " namespace " (:require [clojure.test :refer [deftest is]]))\n" body "\n"))))

(defn- persistent-java-command [classpath]
  [(str (System/getProperty "java.home") java.io.File/separator "bin"
        java.io.File/separator "java")
   "-Xmx256m" "-cp" classpath "clojure.main" "-m" "shard.worker.jvm"])

(defn- persistent-session! [fx command fingerprint worker-id]
  ((requiring-resolve 'shard.runtime.jvm-session/start!)
   {:test-only? true
    :command command :cwd (.getCanonicalPath (:project fx))
    :control-dir (.getCanonicalPath (:base fx))
    :stdout-file (.getCanonicalPath (file (:base fx) (str worker-id ".out")))
    :stderr-file (.getCanonicalPath (file (:base fx) (str worker-id ".err")))
    :worker-id worker-id :runtime-fingerprint fingerprint
    :startup-timeout-ms 30000 :shutdown-timeout-ms 10000}))

(defn- persistent-fingerprint [embedded runtime]
  ((:digest embedded)
   ((:canonical embedded)
    {:runtime :jvm :identity (:identity runtime)
     :session-command (:session-command runtime)})))

(defn- test-worker-thread! [embedded fx workspace session]
  (.mkdirs (io/file workspace))
  (let [answer (promise)
        t (Thread.
           (fn []
             (deliver answer
                      (try
                        ((:worker embedded) (str (:run fx)) (str workspace)
                         "jvm" 15000 nil session)
                        {:status :finished}
                        (catch Throwable t
                          {:status :threw :message (.getMessage t)
                           :data (ex-data t)}))))
           "shard-persistent-claim-fixture")]
    (.setDaemon t true)
    (.start t)
    {:thread t :answer answer}))

(defn- await-fixture-files! [files timeout-ms]
  (let [deadline (+ (System/nanoTime) (* timeout-ms 1000000))]
    (loop []
      (cond
        (every? exists? files) true
        (> (System/nanoTime) deadline) false
        :else (do (Thread/sleep 20) (recur))))))

(defn- complete-worker-thread! [{:keys [^Thread thread answer]}]
  (let [result (deref answer 25000 ::timeout)]
    (.join thread 1000)
    (is (not= ::timeout result) "Injected Shard worker must terminate")
    (is (not (.isAlive thread)) "Worker thread must not leak")
    result))

(deftest persistent-cli-rejects-unsupported-entrypoint-before-claim
  (with-fixture
    (fn [fx]
      (let [command ["java" "-m" "shard.worker.jvm"]
            runtime (persistent-runtime command)]
        (enumerate-persistent! fx runtime [(persistent-job "a" "shard.test-pass-test")])
        (let [r (worker fx)]
          (is (not= 0 (:exit r)))
          (is (str/includes? (:out r) "Unsupported persistent JVM entrypoint")
              (str "Invalid JVM entrypoint must fail before admission: " (:out r)))
          (is (empty? (or (.listFiles (file (:run fx) "claims")) [])))
          (is (empty? (or (.listFiles (file (:run fx) "results")) []))))))))

(deftest persistent-inventory-rejects-unsafe-units
  (with-fixture
    (fn [fx]
      (let [runtime (persistent-runtime ["java" "-m" "shard.worker.jvm"])]
        (doseq [unit [{:type :namespace :name "shard.good-test"}
                      {:type :clojure-namespace :name "no-slash/allowed"}
                      {:type :clojure-namespace :name "shard..bad-test"}]]
          (let [jobs [(assoc (persistent-job "a" "shard.good-test") :unit unit)]
                cfg (file (:base fx) "invalid-persistent.edn")]
            (spit cfg (pr-str {:version 1
                               :project-root (.getCanonicalPath (:project fx))
                               :runtimes {:jvm runtime} :jobs jobs}))
            (let [r (invoke fx "enumerate" (str cfg) (str (:run fx)))]
              (is (not= 0 (:exit r)) (:out r))
              (is (not (exists? (file (:run fx) "jobs.edn")))))))))))

(deftest persistent-jvm-claim-loop-concurrent-reuse-and-dependencies
  (let [cp (not-empty (System/getenv "SHARD_TEST_JVM_CLASSPATH"))
        require-native? (= "1" (System/getenv "SHARD_TEST_REQUIRE_JVM"))]
    (cond
      cp
      (with-fixture
        (fn [fx]
          (let [embedded (persistent-shard-namespace!)
                src (file (:base fx) "native-src")
                real-cp (str cp java.io.File/pathSeparator
                             (.getCanonicalPath (file (System/getProperty "user.dir") "src"))
                             java.io.File/pathSeparator (.getCanonicalPath src))
                command (persistent-java-command real-cp)
                runtime (persistent-runtime command)
                fingerprint (persistent-fingerprint embedded runtime)
                first-release (file (:base fx) "first.release")
                second-release (file (:base fx) "second.release")
                begin (fn [marker release]
                        (str "(deftest synchronized-job "
                             "(spit " (pr-str (str marker)) " \"started\") "
                             "(let [limit (+ (System/nanoTime) 12000000000)] "
                             "(loop [] (when-not (.exists (java.io.File. "
                             (pr-str (str release)) ")) "
                             "(if (< (System/nanoTime) limit) "
                             "(do (Thread/sleep 20) (recur)) "
                             "(throw (ex-info \"test barrier timed out\" {})))))) "
                             "(is true))"))
                first-names ["shard.claim-a-test" "shard.claim-b-test"]
                second-names ["shard.claim-c-test" "shard.claim-d-test"]
                first-markers (mapv #(file (:base fx) (str % ".started")) first-names)
                second-markers (mapv #(file (:base fx) (str % ".started")) second-names)
                jobs [(persistent-job "a" (first first-names))
                      (persistent-job "b" (second first-names))
                      (persistent-job "c" (first second-names) ["a" "b"] 15000)
                      (persistent-job "d" (second second-names) ["a" "b"] 15000)
                      (persistent-job "e" "shard.claim-pass-test" ["c" "d"] 15000)
                      (persistent-job "f" "shard.claim-fail-test" ["c" "d"] 15000)
                      (persistent-job "g" "shard.claim-pass-test" ["f"] 15000)
                      (persistent-job "h" "shard.claim-pass-test" ["e"] 15000)]
                sessions (atom [])
                workers (atom [])]
            (.mkdirs src)
            (doseq [[name marker] (map vector first-names first-markers)]
              (persistent-fixture-ns! src name (begin marker first-release)))
            (doseq [[name marker] (map vector second-names second-markers)]
              (persistent-fixture-ns! src name (begin marker second-release)))
            (persistent-fixture-ns! src "shard.claim-pass-test"
                                    "(deftest passes (is (= 2 (+ 1 1))))")
            (persistent-fixture-ns! src "shard.claim-fail-test"
                                    "(deftest fails (is (= 1 2)))")
            (enumerate-persistent! fx runtime jobs)
            (try
              (reset! sessions [(persistent-session! fx command fingerprint "claim.1")
                                (persistent-session! fx command fingerprint "claim.2")])
              (is (not= (:pid (first @sessions)) (:pid (second @sessions))))
              ;; This is the ONLY seam replaced: production Shard still refuses
              ;; the sessionless CLI, while this test validates the actual
              ;; Shard claim loop, result publication and dependency resolution.
              (with-redefs-fn {(:preflight embedded) (fn [_] true)}
                (fn []
                  (reset! workers
                          (mapv #(test-worker-thread! embedded fx
                                                      (file (:base fx) (str "clone-" %2)) %1)
                                @sessions [1 2]))
                  (is (await-fixture-files! first-markers 12000)
                      "Two workers must execute distinct stage-one jobs concurrently")
                  (spit first-release "release")
                  (is (await-fixture-files! second-markers 12000)
                      "Two workers must continue into separate second jobs")
                  (spit second-release "release")
                  (is (every? #(= :finished (:status %))
                              (mapv complete-worker-thread! @workers)))))
              (let [outcomes (into {} (map (juxt :id identity) (vals (results fx))))
                    report-result (report fx)]
                (is (= #{"a" "b" "c" "d" "e" "f" "g" "h"}
                       (set (keys outcomes))))
                (is (= {:a :passed :b :passed :c :passed :d :passed
                        :e :passed :f :failed :g :blocked :h :passed}
                       (into {} (map (fn [[id r]] [(keyword id) (:status r)]) outcomes))))
                (is (= :fail (get-in report-result [:edn :overall]))
                    (str report-result))
                (is (= 8 (count (or (.listFiles (file (:run fx) "claims")) []))))
                (is (= 8 (count outcomes)))
                (is (every? #(>= (count @(:completed-job-ids %)) 2) @sessions)
                    "Each JVM must execute at least two separately CLAIMED jobs")
                (is (= 7 (reduce + (map #(count @(:completed-job-ids %)) @sessions)))
                    "Seven executable jobs, one blocked dependency")
                (is (not (exists? (file (:workspace fx) "must-not-run-fallback-subprocess")))))
              (finally
                (spit first-release "force release")
                (spit second-release "force release")
                (doseq [w @workers] (complete-worker-thread! w))
                (doseq [s @sessions]
                  ((requiring-resolve 'shard.runtime.jvm-session/abort!) s)))))))
      require-native? (is false "SHARD_TEST_JVM_CLASSPATH missing for mandatory live claim test")
      :else (println "SKIP persistent-jvm-claim-loop-concurrent-reuse-and-dependencies: set SHARD_TEST_JVM_CLASSPATH"))))

(deftest persistent-jvm-lost-session-keeps-claim-incomplete
  (let [cp (not-empty (System/getenv "SHARD_TEST_JVM_CLASSPATH"))
        require-native? (= "1" (System/getenv "SHARD_TEST_REQUIRE_JVM"))]
    (cond
      cp
      (with-fixture
        (fn [fx]
          (let [embedded (persistent-shard-namespace!)
                src (file (:base fx) "native-src")
                real-cp (str cp java.io.File/pathSeparator
                             (.getCanonicalPath (file (System/getProperty "user.dir") "src"))
                             java.io.File/pathSeparator (.getCanonicalPath src))
                command (persistent-java-command real-cp)
                runtime (persistent-runtime command)
                fingerprint (persistent-fingerprint embedded runtime)
                s (atom nil)]
            (.mkdirs src)
            (persistent-fixture-ns! src "shard.claim-timeout-test"
                                    "(deftest waits-forever (Thread/sleep 5000) (is true))")
            (enumerate-persistent! fx runtime
                                   [(persistent-job "a-timeout" "shard.claim-timeout-test" [] 200)])
            (try
              (reset! s (persistent-session! fx command fingerprint "timed.1"))
              (with-redefs-fn {(:preflight embedded) (fn [_] true)}
                (fn []
                  (let [w (test-worker-thread! embedded fx (file (:base fx) "clone-1") @s)
                        outcome (complete-worker-thread! w)]
                    (is (= :threw (:status outcome)) (pr-str outcome)))))
              (is (= :poisoned @(:phase @s)))
              (is (not (.isAlive ^Process (:process @s))))
              (let [evidence ((requiring-resolve 'shard.runtime.jvm-session/termination-evidence) @s)]
                (is (= :verified (:status evidence)))
                (is (= :forced (:mode evidence)))
                (is (= :test-child (:scope evidence)))
                (is (= (get-in @s [:identity :session-id]) (:session-id evidence))))
              (let [probe (exec! (:project fx)
                                 ["python3" "-c"
                                  "import os,signal; fd=os.pidfd_open(os.getpid()); os.close(fd); assert hasattr(signal,'pidfd_send_signal')"]
                                 {})]
                (when (zero? (:exit probe))
                  (is (str/includes? (slurp (file (:base fx) "timed.1.out"))
                                     "Full thread dump")
                      "Live HotSpot timeout must request a thread dump before teardown")))
              (is (= 1 (count (or (.listFiles (file (:run fx) "claims")) []))))
              (is (empty? (results fx)) "Timed-out claim must NOT have a terminal receipt yet")
              (let [r (report fx)
                    entry (first (get-in r [:edn :jobs]))
                    evidence (:timeout-evidence entry)
                    f (file (:run fx) "claims" "a-timeout" "timeout.edn")]
                (is (exists? f))
                (is (not= 0 (:exit r)))
                (is (= :incomplete (get-in r [:edn :overall])) (pr-str r))
                (is (= :claimed-without-result (:status entry)))
                (is (= :timed-out (:execution-outcome entry)))
                (is (= :response-timeout (:reason evidence)))
                (is (= 200 (:timeout-ms evidence)))
                (is (and (integer? (:elapsed-ms evidence)) (<= 200 (:elapsed-ms evidence))))
                (is (not (contains? entry :duration-ms)))
                (when (exists? f)
                  (let [record (edn/read-string (slurp f))
                        prefix (str "jvm-" (:worker-id record))
                        logs [(str prefix ".stderr.log") (str prefix ".stdout.log")]
                        run (:run fx)]
                    (doseq [name logs] (spit (file run "logs" name) "session diagnostics"))
                    (is (= (mapv #(str "logs/" %) logs)
                           (get-in (report fx) [:edn :jobs 0 :session-diagnostic-logs])))
                    (is (str/includes? (:out (invoke fx "explain" (str run)))
                                       "JVM diagnostic log (may contain thread dump)"))
                    (spit f (pr-str (assoc record :timeout-ms 999)))
                    (is (nil? (:edn (report fx)))))))
              (finally
                (when @s ((requiring-resolve 'shard.runtime.jvm-session/abort!) @s)))))))
      require-native? (is false "SHARD_TEST_JVM_CLASSPATH missing for mandatory JVM timeout test")
      :else (println "SKIP persistent-jvm-lost-session-keeps-claim-incomplete: set SHARD_TEST_JVM_CLASSPATH"))))



;; v1122: verify the *owned* production lifecycle, not just injection via the
;; six-argument worker! fixture.  Only the external JVM session interface and
;; Linux sandbox preflight are replaced in these tests.  Inventory publication,
;; worker initialization, runtime validation, atomic claims, execution routing,
;; dependency policy, receipts and report reconciliation run unchanged.
;; These tests do NOT assert native Bubblewrap admission; the opt-in native
;; acceptance gate is in shard.runtime-admission-test.
(defn- owned-session-vars [embedded]
  (let [vars {:start (requiring-resolve 'shard.runtime.jvm-session/start!)
              :run (requiring-resolve 'shard.runtime.jvm-session/run!)
              :stop (requiring-resolve 'shard.runtime.jvm-session/stop!)
              :abort (requiring-resolve 'shard.runtime.jvm-session/abort!)
              :active (ns-resolve (-> (:worker embedded) meta :ns)
                                  'active-jvm-session)}]
    (when-not (every? some? (vals vars))
      (throw (ex-info "Production JVM lifecycle fixture seam changed" {})))
    vars))

(defn- claimed-ids [fx]
  (set (map #(.getName ^java.io.File %)
            (or (.listFiles (file (:run fx) "claims")) []))))

(defn- recorded-statuses [fx]
  (into {} (map (fn [[filename receipt]]
                  [(str/replace filename #"\.edn$" "") (:status receipt)])
                (results fx))))

(defn- owned-persistent-runtime! [fx]
  ;; Production staging now requires a real deps.edn and an admitted Clojure
  ;; CLI entrypoint.  Exercise alias sanitization as well as session ownership.
  (spit (file (:workspace fx) "deps.edn")
        (pr-str {:aliases {:test {:main-opts ["-m" "wrong.test.main"]}}}))
  (persistent-runtime ["clojure" "-M:test" "-m" "shard.worker.jvm"]))

(deftest persistent-owned-session-admitted-before-claim-and-reused
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            vars (owned-session-vars embedded)
            runtime (owned-persistent-runtime! fx)
            fingerprint (persistent-fingerprint embedded runtime)
            jobs [(persistent-job "a" "shard.owned-pass-test")
                  (persistent-job "b" "shard.owned-fail-test")
                  (persistent-job "c" "shard.owned-blocked-test" ["b"] 10000)
                  (persistent-job "d" "shard.owned-after-failure-test")]
            events (atom [])
            session {:identity {:runtime-fingerprint fingerprint}
                     :phase (atom :active)
                     :admitted? true}]
        (enumerate-persistent! fx runtime jobs)
        (with-redefs-fn
          {(:preflight embedded) (fn [_] (swap! events conj :preflight))
           (:start vars)
           (fn [opts]
             (is (= #{:command :cwd :control-dir :stdout-file :stderr-file
                      :worker-id :runtime-fingerprint :admission}
                    (set (keys opts))))
             (is (re-matches #"[0-9a-f]{64}" (:runtime-fingerprint opts)))
             (is (= ["clojure" "-Sdeps"] (subvec (:command opts) 0 2)))
             (is (= ["-M:shard.runtime/entry-0:shard.runtime/worker"
                     "-m" "shard.worker.jvm"]
                    (subvec (:command opts) 3)))
             (is (not (str/includes? (nth (:command opts) 2) "wrong.test.main"))
                 "An alias with :main-opts must be sanitized before JVM startup")
             (is (= (.getCanonicalPath (:workspace fx)) (:cwd opts)))
             (is (= (:cwd opts) (get-in opts [:admission :workspace])))
             (is (= (.getCanonicalPath (:run fx))
                    (get-in opts [:admission :run-dir])))
             (is (str/starts-with? (:control-dir opts)
                                   (.getCanonicalPath (:workspace fx))))
             (is (str/starts-with? (:stdout-file opts)
                                   (.getCanonicalPath (:run fx))))
             (is (= #{} (claimed-ids fx))
                 "Native admission and handshake must finish before first claim")
             (swap! events conj :start)
             session)
           (:run vars)
           (fn [s id namespace timeout]
             (is (identical? session s))
             (is (pos? timeout))
             (swap! events conj [:run id namespace])
             {:type :result :status (if (= "b" id) :failed :passed)
              :job-id id})
           (:stop vars)
           (fn [s]
             (is (identical? session s))
             (swap! events conj :stop)
             (reset! (:phase s) :stopped))
           (:abort vars)
           (fn [_] (swap! events conj :unexpected-abort))}
          (fn []
            ((:worker embedded) (str (:run fx)) (str (:workspace fx)) "jvm" 1000 nil)))
        (is (= [:preflight :start
                [:run "a" "shard.owned-pass-test"]
                [:run "b" "shard.owned-fail-test"]
                [:run "d" "shard.owned-after-failure-test"]
                :stop]
               @events)
            "One admitted session must run multiple claimed jobs, then shut down once")
        (is (= {"a" :passed "b" :failed "c" :blocked "d" :passed}
               (recorded-statuses fx)))
        (is (= #{"a" "b" "c" "d"} (claimed-ids fx)))
        (is (= :fail (get-in (report fx) [:edn :overall])))
        (is (= :stopped @(:phase session)))
        (is (nil? @@(:active vars)))))))

(deftest persistent-owned-session-refuses-admission-before-any-claim
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            vars (owned-session-vars embedded)
            events (atom [])]
        (enumerate-persistent!
         fx (owned-persistent-runtime! fx)
         [(persistent-job "a" "shard.should-never-execute-test")])
        (let [error (try
                      (with-redefs-fn
                        {(:preflight embedded) (fn [_] (swap! events conj :preflight))
                         (:start vars) (fn [_]
                                         (swap! events conj :admission-refused)
                                         (throw (ex-info "Native Bubblewrap probe refused"
                                                         {:reason :admission})))
                         (:run vars) (fn [& _] (swap! events conj :unexpected-run))
                         (:stop vars) (fn [& _] (swap! events conj :unexpected-stop))
                         (:abort vars) (fn [& _] (swap! events conj :unexpected-abort))}
                        (fn []
                          ((:worker embedded) (str (:run fx))
                           (str (:workspace fx)) "jvm" 0 nil)
                          nil))
                      (catch clojure.lang.ExceptionInfo e e))]
          (is (instance? clojure.lang.ExceptionInfo error))
          (is (= :admission (:reason (ex-data error))))
          (is (= [:preflight :admission-refused] @events))
          (is (empty? (claimed-ids fx)))
          (is (empty? (results fx)))
          (is (= :incomplete (get-in (report fx) [:edn :overall]))))))))

(deftest persistent-owned-session-failure-poisons-and-retains-incomplete-claim
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            vars (owned-session-vars embedded)
            session {:phase (atom :active) :admitted? true}
            events (atom [])
            runtime (owned-persistent-runtime! fx)]
        (enumerate-persistent!
         fx runtime [(persistent-job "a" "shard.owned-first-test")
                     (persistent-job "b" "shard.owned-crash-test")
                     (persistent-job "c" "shard.owned-never-test")])
        (let [error (try
                      (with-redefs-fn
                        {(:preflight embedded) (fn [_] true)
                         (:start vars) (fn [_] (swap! events conj :start) session)
                         (:run vars) (fn [_ id _ _]
                                       (swap! events conj [:run id])
                                       (if (= "b" id)
                                         (do (reset! (:phase session) :poisoned)
                                             (throw (ex-info "JVM control socket lost"
                                                             {:reason :session-lost})))
                                         {:type :result :status :passed}))
                         (:stop vars) (fn [& _] (swap! events conj :unexpected-stop))
                         (:abort vars) (fn [s]
                                         (swap! events conj :abort)
                                         (is (identical? session s)))}
                        (fn []
                          ((:worker embedded) (str (:run fx))
                           (str (:workspace fx)) "jvm" 0 nil)
                          nil))
                      (catch clojure.lang.ExceptionInfo e e))]
          (is (instance? clojure.lang.ExceptionInfo error))
          (is (= :session-lost (:reason (ex-data error))))
          (is (= [:start [:run "a"] [:run "b"] :abort] @events))
          (is (= #{"a" "b"} (claimed-ids fx)))
          (is (= {"a" :passed} (recorded-statuses fx))
              "Never publish invented receipts after transport failure")
          (is (not (exists? (file (:run fx) "claims" "b" "timeout.edn")))
              "A generic transport failure is not a confirmed timeout")
          (is (= :incomplete (get-in (report fx) [:edn :overall])))
          (is (nil? @@(:active vars))))))))

(deftest persistent-owned-session-unverified-teardown-retains-handle
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            vars (owned-session-vars embedded)
            session {:phase (atom :active) :admitted? true}
            events (atom [])]
        (enumerate-persistent! fx (owned-persistent-runtime! fx)
                               [(persistent-job "a" "shard.owned-pass-test")])
        (try
          (let [error (try
                        (with-redefs-fn
                          {(:preflight embedded) (fn [_] true)
                           (:start vars) (fn [_] (swap! events conj :start) session)
                           (:run vars) (fn [& _]
                                         (swap! events conj :run)
                                         {:type :result :status :passed})
                           (:stop vars) (fn [_]
                                          (swap! events conj :stop)
                                          (throw (ex-info "Descendants still live"
                                                          {:reason :termination-unverified})))
                           (:abort vars) (fn [& _]
                                           (swap! events conj :unexpected-abort))}
                          (fn []
                            ((:worker embedded) (str (:run fx))
                             (str (:workspace fx)) "jvm" 0 nil)
                            nil))
                        (catch clojure.lang.ExceptionInfo e e))]
            (is (instance? clojure.lang.ExceptionInfo error))
            (is (= :termination-unverified (:reason (ex-data error))))
            (is (= [:start :run :stop] @events))
            (is (identical? session @@(:active vars))
                "Unverified process teardown must retain the active session for the interruption hook")
            (is (= {"a" :passed} (recorded-statuses fx)))
            (is (= :active @(:phase session))))
          (finally
            ;; The fixture has no actual JVM process. Never leave this fake
            ;; global interrupt state behind for another test.
            (reset! @(:active vars) nil)))))))

(deftest persistent-owned-session-refuses-bad-runtime-fingerprint-before-claim
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            vars (owned-session-vars embedded)
            events (atom [])
            wrong-session {:identity {:runtime-fingerprint (apply str (repeat 64 "0"))}
                           :phase (atom :active)}]
        (enumerate-persistent! fx (persistent-runtime ["/bad/command"])
                               [(persistent-job "a" "shard.should-never-run-test")])
        (let [error (try
                      (with-redefs-fn
                        {(:preflight embedded) (fn [& _] (swap! events conj :preflight))
                         (:start vars) (fn [& _] (swap! events conj :unexpected-start))
                         (:run vars) (fn [& _] (swap! events conj :unexpected-run))}
                        (fn []
                          ((:worker embedded) (str (:run fx)) (str (:workspace fx))
                           "jvm" 0 nil wrong-session)
                          nil))
                      (catch clojure.lang.ExceptionInfo e e))]
          (is (instance? clojure.lang.ExceptionInfo error))
          (is (str/includes? (.getMessage error) "fingerprint"))
          (is (empty? @events))
          (is (empty? (claimed-ids fx)))
          (is (empty? (results fx))))))))



(deftest persistent-owned-session-interruption-retains-unreported-claim
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            vars (owned-session-vars embedded)
            interrupted-var (ns-resolve (-> (:worker embedded) meta :ns)
                                        'worker-interrupted?)
            _ (when-not interrupted-var
                (throw (ex-info "Worker interruption fixture seam changed" {})))
            interrupted @interrupted-var
            session {:phase (atom :active) :admitted? true}
            events (atom [])]
        (enumerate-persistent! fx (owned-persistent-runtime! fx)
                               [(persistent-job "a" "shard.interrupted-test")])
        (try
          (let [error (try
                        (with-redefs-fn
                          {(:preflight embedded) (fn [_] true)
                           (:start vars) (fn [_] (swap! events conj :start) session)
                           (:run vars) (fn [_ _ _ _]
                                         (swap! events conj :run)
                                         ;; Simulate the worker's interruption
                                         ;; handler invalidating this session while
                                         ;; a namespace is executing.
                                         (reset! interrupted true)
                                         (reset! (:phase session) :poisoned)
                                         {:type :result :status :passed})
                           (:stop vars) (fn [& _] (swap! events conj :unexpected-stop))
                           (:abort vars) (fn [_] (swap! events conj :abort))}
                          (fn []
                            ((:worker embedded) (str (:run fx))
                             (str (:workspace fx)) "jvm" 0 nil)
                            nil))
                        (catch clojure.lang.ExceptionInfo e e))]
            (is (instance? clojure.lang.ExceptionInfo error))
            (is (str/includes? (.getMessage error) "interrupted"))
            (is (= [:start :run :abort] @events))
            (is (= #{"a"} (claimed-ids fx)))
            (is (empty? (results fx))
                "An interrupted successful command MUST NOT publish success")
            (is (= :incomplete (get-in (report fx) [:edn :overall]))))
          (finally
            (reset! interrupted false)))))))

;; v1177: Gesso's Chromium gates require a short *in-sandbox* TMPDIR.
;; The real worker's clone-based TMPDIR can exceed the AF_UNIX sun_path limit
;; once Chromium appends org.chromium.Chromium.*/SingletonSocket.  Using /tmp
;; is safe because every job has a private Bubblewrap /tmp tmpfs.
(deftest browser-gates-use-short-private-sandbox-tmp
  (let [embedded (persistent-shard-namespace!)
        ns (-> (:worker embedded) meta :ns)
        configure (ns-resolve ns 'configure-browser-gate!)
        java-options (ns-resolve ns 'java-tool-options-for-worker)
        private-temp "/home/user/very/long/clone/.ygg/shard-worker-env/uuid/tmp"]
    (is (every? some? [configure java-options]))
    (doseq [gate [:browser :browser:integration]]
      (let [env (doto (java.util.HashMap.)
                  (.put "TMPDIR" private-temp)
                  (.put "TMP" private-temp)
                  (.put "TEMP" private-temp)
                  (.put "GESSO_CHROMIUM" "/usr/bin/chromium"))]
        (configure {:gate gate} env)
        (is (= "/tmp" (.get env "TMPDIR")))
        (is (= "/tmp" (.get env "TMP")))
        (is (= "/tmp" (.get env "TEMP")))
        (is (= "/usr/bin/chromium" (.get env "GESSO_CHROMIUM"))
            "Preserve explicit Chromium executable; no GPU wrapper")
        (is (str/includes? (java-options nil (.get env "TMPDIR") "/private/home")
                           "-Djava.io.tmpdir=\"/tmp\""))))
    (let [env (doto (java.util.HashMap.)
                (.put "TMPDIR" private-temp)
                (.put "TMP" private-temp)
                (.put "TEMP" private-temp))]
      (configure {:gate :jvm} env)
      (is (= private-temp (.get env "TMPDIR")))
      (is (= private-temp (.get env "TMP")))
      (is (= private-temp (.get env "TEMP"))))))

(deftest browser-sandbox-has-private-short-scratch
  (let [embedded (persistent-shard-namespace!)
        ns (-> (:worker embedded) meta :ns)
        command (ns-resolve ns 'sandbox-command)
        opts (command (file "/tmp") ["true"])]
    (is (every? some? [command opts]))
    (is (some #{"--tmpfs"} opts))
    (is (some (fn [[a b]] (and (= a "--tmpfs") (= b "/tmp")))
              (partition 2 1 opts))
        "Short /tmp is still a per-job tmpfs, never the shared host /tmp")))

;; Duration history is derived from validated immutable run evidence.
;; Scoped runs must not erase unrelated observations; completed failures
;; count as occupied time, but missing receipts and execution errors do not.
(defn- seed-schedule-history-run!
  [fx ordinal jobs observations]
  (let [run (file (:project fx) ".ygg" "runs"
                  (format "run-20261029-%06d-history" ordinal))
        historical (assoc fx :run run)]
    (.mkdirs (file (:project fx) ".ygg" "runs"))
    (enumerate! historical jobs)
    (let [manifest (read-manifest historical)]
      (doseq [[id {:keys [status duration-ms]}] observations]
        (seed-explain-result! historical id status "historical timing evidence\n")
        (let [path (file run "results" (str id ".edn"))]
          (spit path (pr-str (assoc (edn/read-string (slurp path))
                                    :duration-ms duration-ms)))))
      (spit (file run "schedule.edn")
            (pr-str {:format :shard/schedule :version 1
                     :inventory-sha256 (:inventory-sha256 manifest)
                     :worker-count 1 :runtimes [:jvm]
                     :queues [(mapv :id jobs)]
                     :estimated-ms (zipmap (map :id jobs) (repeat 1000))})))
    run))

(deftest scheduling-uses-bounded-per-job-history-not-latest-scoped-run
  (with-fixture
    (fn [fx]
      (let [a (job "alpha" ["true"])
            b (job "beta" ["true"])
            c (job "gamma" ["true"])
            jobs [a b c]
            embedded (persistent-shard-namespace!)
            shard-ns (-> (:worker embedded) meta :ns)
            prepare (ns-resolve shard-ns 'prepare-schedule)
            report-data (ns-resolve shard-ns 'report-data!)
            specs [{:index 1 :workspace (str (:workspace fx)) :runtime :jvm}]]
        (is (some? prepare))
        ;; Very old measurements must not affect the rolling eight-sample
        ;; average, while beta's older valid measurement must survive ten
        ;; newer *scoped* runs that do not include beta at all.
        (seed-schedule-history-run! fx 1 [a b]
                                    {"alpha" {:status :passed :duration-ms 900000}
                                     "beta"  {:status :passed :duration-ms 45000}})
        (doseq [index (range 2 12)]
          (seed-schedule-history-run!
            fx index [a]
            {"alpha" {:status :passed
                       :duration-ms (cond (<= index 3) 900000
                                          (= index 11) 9000
                                          :else 1000)}}))
        (let [failed (seed-schedule-history-run!
                       fx 12 [a]
                       {"alpha" {:status :failed :duration-ms 10}})
              incomplete (seed-schedule-history-run! fx 13 [a] {})
              _ (is (= :fail (:overall (report-data (str failed) false))))
              _ (is (= :incomplete (:overall (report-data (str incomplete) false))))
              current (do (enumerate! fx jobs) (read-manifest fx))
              schedule (prepare (:project fx) current specs)]
          (is (= 1876 (get-in schedule [:estimated-ms "alpha"]))
              "The eight newest valid durations include the completed failure")
          (is (= 45000 (get-in schedule [:estimated-ms "beta"]))
              "Ten unrelated scoped runs must not discard beta history")
          (is (= 45000 (get-in schedule [:estimated-ms "gamma"]))
              "Unseen jobs use the median of current rolling estimates")
          (is (= :lpt (:origin schedule))
              "A previous scoped queue cannot warm-start a different inventory")
          (is (= #{"alpha" "beta" "gamma"}
                 (set (mapcat identity (:queues schedule)))))
          ;; A successful subsequent run updates alpha's rolling window;
          ;; it doesn't accumulate a lifetime average of the old 900s runs.
          (seed-schedule-history-run!
            fx 14 [a] {"alpha" {:status :passed :duration-ms 9000}})
          (is (= 2876 (get-in (prepare (:project fx) current specs)
                              [:estimated-ms "alpha"]))))))))

(deftest scheduling-empty-history-retains-safe-default
  (with-fixture
    (fn [fx]
      (let [jobs [(job "new" ["true"])]
            embedded (persistent-shard-namespace!)
            shard-ns (-> (:worker embedded) meta :ns)
            prepare (ns-resolve shard-ns 'prepare-schedule)
            _ (enumerate! fx jobs)
            schedule (prepare (:project fx) (read-manifest fx)
                              [{:index 1 :workspace (str (:workspace fx))
                                :runtime :jvm}])]
        (is (= 60000 (get-in schedule [:estimated-ms "new"])))
        (is (= :lpt (:origin schedule)))))))

(deftest scheduling-allocates-by-predicted-runtime-work-not-job-count
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            ns (-> (:worker embedded) meta :ns)
            specs (ns-resolve ns 'worker-specs)
            profile (ns-resolve ns 'runtime-worker-quotas)
            clones (mapv (fn [i] {:mountpoint (str (file (:base fx) "clone" (str i)))})
                         (range 6))
            ;; 100 cheap jobs should NOT get five workers while four very
            ;; expensive gates receive only one.
            jobs (vec (concat (for [i (range 100)]
                                (assoc (job (str "cheap-" i) ["true"])
                                       :runtime :cheap))
                              (for [i (range 4)]
                                (assoc (job (str "expensive-" i) ["true"])
                                       :runtime :expensive))))
            estimates (into {} (for [{:keys [id runtime]} jobs]
                                 [id (if (= runtime :cheap) 100 100000)]))
            quotas (profile jobs estimates 6)
            assigned (specs clones jobs estimates)]
        (is (= 6 (count assigned)))
        (is (= 6 (reduce + (vals quotas))))
        (is (= (frequencies (map :runtime assigned)) quotas))
        (is (= 2 (:cheap quotas)) "Cheap tests need far fewer workers")
        (is (= 4 (:expensive quotas)) "Expensive tests receive one worker per costly job")
        (is (= assigned (specs clones jobs estimates))
            "Scheduling must remain deterministic")
        (is (= {:cheap 1 :expensive 1}
               (profile jobs estimates 2))
            "Every declared runtime gets one worker if only two exist")))))

(deftest scheduling-handoff-requires-claims-but-not-sibling-completion
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            ns (-> (:worker embedded) meta :ns)
            eligible? (ns-resolve ns 'runtime-work-fully-claimed?)
            pick (ns-resolve ns 'reassignment-target)
            java-jobs [(assoc (job "a" ["true"]) :runtime :jvm)
                       (assoc (job "b" ["true"]) :runtime :jvm)]
            node-jobs [(assoc (job "x" ["true"]) :runtime :node)
                       (assoc (job "y" ["true"]) :runtime :node)]
            jobs (vec (concat java-jobs node-jobs))
            manifest {:jobs jobs}
            run (:run fx)
            claims (file run "claims")
            results {"a" {:status :passed}}
            estimate {"x" 90000 "y" 10000}]
        (.mkdirs claims)
        (is (false? (eligible? run manifest results :jvm))
            "Unclaimed unfinished work forbids handoff")
        (.mkdirs (file claims "b"))
        (is (true? (eligible? run manifest results :jvm))
            "A sibling may still be executing its already-claimed job")
        (is (= :node (pick run manifest results :jvm estimate {})))
        (.mkdirs (file claims "x"))
        (.mkdirs (file claims "y"))
        (is (nil? (pick run manifest results :jvm estimate {}))
            "No worker is spawned when there is no ready unclaimed work")))))

(deftest supervisor-hands-off-drained-worker-before-sibling-finishes
  ;; Black-box supervisor + claims regression. Two :jvm workers start; one
  ;; finishes its own claimed jobs while the other is still running.  The
  ;; released clone may take ready :node work rather than waiting for the
  ;; final JVM result (unlike the former runtime-wide drain rule).
  (with-fixture
    (fn [fx]
      (let [jvm-jobs (mapv (fn [i]
                             (assoc (job (str "j" i)
                                         ["sh" "-c"
                                          (if (= i 4) "sleep 2" "sleep 0.2")])
                                    :runtime :jvm :timeout-ms 15000))
                           (range 5))
            node-jobs (mapv (fn [i]
                              (assoc (job (str "n" i)
                                          ["sh" "-c" "sleep 2"])
                                     :runtime :node :timeout-ms 15000))
                            (range 3))
            jobs (vec (concat jvm-jobs node-jobs))]
        (git-project! fx jobs)
        (let [env (ygg-shim! fx)
              r (exec! (:project fx)
                       [(:bb fx) (:shard fx) "run" "--workers" "3"
                        "--inventory" (:bb fx) "inventory.clj"]
                       env 45000)]
          (is (= 0 (:exit r)) (:out r))
          (is (str/includes? (:out r) "SHARD WORKER HANDOFF")
              "An idle JVM clone should help while a sibling JVM is active")
          (is (str/includes? (:out r) "SHARD REPORT pass")
              "Handoffs must preserve exact-once receipt completion"))))))

(deftest readable-report-preserves-edn-and-surfaces-fatal-cause
  (with-fixture
    (fn [fx]
      (enumerate! fx [(job "alpha" ["bash" "-c" "exit 1"])
                      (job "beta" ["bash" "-c" "true"])])
      (seed-explain-result! fx "alpha" :failed
                            (str "ERROR in (example) (test.clj:10)\n"
                                 "  actual: Browser closed\n"
                                 "Caused by: TargetClosedError\n"
                                 "[pid=55][err] FATAL: Socket path too long: /long/path/SingletonSocket\n"))
      (seed-explain-result! fx "beta" :passed "ok\n")
      (let [human (invoke fx "report" (str (:run fx)))
            machine (report fx)]
        (is (= 1 (:exit human)))
        (is (= 1 (:exit machine)))
        (is (= :fail (get-in machine [:edn :overall])))
        (is (str/includes? (:out human) "SHARD REPORT fail"))
        (is (str/includes? (:out human) "OUTCOMES"))
        (is (str/includes? (:out human) "EXECUTION"))
        (is (str/includes? (:out human) "Fatal diagnostic:"))
        (is (str/includes? (:out human) "Socket path too long"))
        (is (< (.indexOf ^String (:out human) "Fatal diagnostic:")
               (.indexOf ^String (:out human) "Failure entries:")))
        (is (not (str/includes? (:out (invoke fx "report" (str (:run fx)) "--edn"))
                                 "OUTCOMES")))
        (let [vivid (exec! (:project fx)
                           [(:bb fx) (:shard fx) "report" (str (:run fx))]
                           {"YGG_COLOR" "always" "YGG_UNICODE" "always"})
              edn-vivid (exec! (:project fx)
                               [(:bb fx) (:shard fx) "report" (str (:run fx)) "--edn"]
                               {"YGG_COLOR" "always" "YGG_UNICODE" "always"})]
          (is (str/includes? (:out vivid) "\u001b["))
          (is (str/includes? (:out vivid) "─"))
          (is (str/includes? (:out vivid) "Socket path too long"))
          (is (not (str/includes? (:out edn-vivid) "\u001b[")))
          (is (= :fail (:overall (edn/read-string (:out edn-vivid))))))))))

(deftest readable-ygg-timeline-summary-and-details
  (with-fixture
    (fn [fx]
      (enumerate! fx [(job "alpha" ["bash" "-c" "true"])
                      (job "beta" ["bash" "-c" "true"])])
      (seed-explain-result! fx "alpha" :passed "ok\n")
      (seed-explain-result! fx "beta" :passed "ok\n")
      (let [runs (file (:project fx) ".ygg" "runs")
            destination (file runs "run-output-fixture")
            ygg-path (file (System/getProperty "user.dir") "ygg")
            wrapper (file (:bin fx) "shard")
            _ (.mkdirs runs)
            _ (Files/move (.toPath (:run fx)) (.toPath destination)
                          (make-array java.nio.file.CopyOption 0))]
        (spit wrapper (str "#!/bin/sh\nexec " (pr-str (:bb fx)) " "
                           (pr-str (:shard fx)) " \"$@\"\n"))
        (.setExecutable wrapper true)
        (let [args [(:bb fx) (str ygg-path) "timeline" "--run"
                    "run-output-fixture" (str (:project fx))]
              full (exec! (:project fx) args {})
              brief (exec! (:project fx) (into (subvec (vec args) 0 3)
                                             (concat ["--summary"] (subvec (vec args) 3))) {})
              alias (exec! (:project fx)
                           [(:bb fx) (str ygg-path) "report" "--timeline"
                            "--summary" "--run" "run-output-fixture"
                            (str (:project fx))] {})
              rejected (exec! (:project fx)
                              [(:bb fx) (str ygg-path) "jobs" "--summary"
                               "--run" "run-output-fixture"
                               (str (:project fx))] {})]
          (is (= 0 (:exit full)) (:out full))
          (is (= 0 (:exit brief)) (:out brief))
          (is (= 0 (:exit alias)) (:out alias))
          (is (not= 0 (:exit rejected)))
          (is (str/includes? (:out rejected) "--summary is supported only"))
          (is (str/includes? (:out brief) "SHARD     SLOT PHASE"))
          (is (str/includes? (:out brief) "Last completed job:"))
          (is (not (str/includes? (:out brief) "PER-SHARD JOB DETAILS")))
          (is (str/includes? (:out full) "PER-SHARD JOB DETAILS"))
          (is (str/includes? (:out full) "alpha")))))))

;; v1204: Path-driven selection discovers a real JVM namespace corpus on
;; demand, rather than accepting a hand-maintained or prewritten inventory.
(deftest path-selector-recursively-restricts-discovered-jvm-jobs
  (with-fixture
    (fn [fx]
      (let [project (:project fx)
            paths ["test/demo/core_test.clj"
                   "test/demo/nested/feature_test.cljc"
                   "test/elsewhere/other_test.clj"
                   "src/demo/core.clj"]
            names ["demo.core-test" "demo.nested.feature-test"
                   "elsewhere.other-test"]
            jobs (mapv (fn [n] {:id (str "gesso-jvm-" n)
                                :gate :jvm :runtime :gesso-jvm
                                :unit {:type :gesso-jvm-namespace :name n}
                                :command ["bb" "script/gesso_test.clj"
                                          "jvm:namespace:prepared" n]
                                :depends-on [] :timeout-ms 30000 :requires #{}})
                       names)
            runtimes {:gesso-jvm {:identity "test"
                                  :capabilities #{}
                                  :execution :persistent-jvm
                                  :session-command ["clojure" "-M:test:formal"
                                                    "-m" "shard.worker.jvm"]}}
            _ (doseq [path paths]
                (let [f (file project path)]
                  (.mkdirs (.getParentFile f))
                  (spit f "(ns fixture)\n")))
            embedded (persistent-shard-namespace!)
            n (:ns (meta (:worker embedded)))
            select (var-get (ns-resolve n 'path-inventory!))
            parse (var-get (ns-resolve n 'parse-run-options!))
            inventory {:jobs jobs :runtimes runtimes}
            ids (fn [selection] (set (map :id (:jobs selection))))]
        (is (= #{"gesso-jvm-demo.core-test" "gesso-jvm-demo.nested.feature-test"}
               (ids (select project "test/demo" inventory))))
        (is (= #{"gesso-jvm-demo.nested.feature-test"}
               (ids (select project "test/demo/nested" inventory))))
        (is (= #{"gesso-jvm-demo.core-test"}
               (ids (select project "test/demo/core_test.clj" inventory))))
        (is (= #{"gesso-jvm-demo.core-test" "gesso-jvm-demo.nested.feature-test"}
               (ids (select project "src/demo" inventory))))
        (is (= #{"gesso-jvm-demo.core-test"}
               (ids (select project "src/demo/core.clj" inventory))))
        (is (= {:workers 6 :scope nil :path "test/demo"}
               (parse ["--path" "test/demo" "--workers" "6"])))
        (is (thrown? Exception
              (parse ["--workers" "2" "--scope" "jvm" "--path" "test/demo"])))
        (is (thrown? Exception
              (parse ["--workers" "2" "--path" "test/demo" "--inventory" "bb" "x"])))
        (doseq [invalid ["../outside" ".git" "test/empty" "test/elsewhere/other.clj"]]
          (is (thrown? Exception (select project invalid inventory)) invalid))
        ;; The selected test file may NOT be a symlink out of the tree.
        (let [external (file (:base fx) "outside_test.clj")
              link (file project "test/demo/unsafe_test.clj")]
          (spit external "(ns demo.unsafe-test)\n")
          (Files/createSymbolicLink (.toPath link) (.toPath external) attrs)
          (is (thrown? Exception (select project "test/demo/unsafe_test.clj"
                                         inventory))))))))

;; v1208: namespace shorthand is resolved from actual discovered JVM jobs,
;; never a saved inventory file or a substring/guess-based path mapping.
(deftest namespace-selection-is-recursive-deterministic-and-ambiguity-safe
  (let [embedded (persistent-shard-namespace!)
        n (:ns (meta (:worker embedded)))
        select (var-get (ns-resolve n 'namespace-inventory!))
        parse (var-get (ns-resolve n 'parse-run-options!))
        names ["gesso.model.command-test"
               "gesso.model.tx-model-test"
               "gesso.model.deep.other-test"
               "gesso.live.model-test"
               "gesso.live.application-preflight.semantic-audit-test"
               "gesso.live.application-preflight.relational-definition.sequence-test"
               "gesso.choreo.semantics-test"]
        jvm-job (fn [name]
                  {:id (str "gesso-jvm-" name)
                   :gate :jvm :runtime :gesso-jvm
                   :unit {:type :gesso-jvm-namespace :name name}
                   :command ["bb" "script/gesso_test.clj"
                             "jvm:namespace:prepared" name]
                   :depends-on [] :timeout-ms 30000 :requires #{}})
        inventory {:runtimes {:gesso-jvm {:execution :persistent-jvm}}
                   :jobs (mapv jvm-job names)}
        chosen (fn [selector]
                 (set (map #(get-in % [:unit :name])
                           (:jobs (select selector inventory)))))]
    (is (= (chosen "model") (chosen "gesso.model")))
    (is (= #{"gesso.model.command-test"
             "gesso.model.tx-model-test"
             "gesso.model.deep.other-test"}
           (chosen "model"))
        "The model subtree wins over a terminal model-test in gesso.live")
    (is (= #{"gesso.model.command-test"} (chosen "model.command")))
    (is (= #{"gesso.model.command-test"} (chosen "gesso.model.command-test")))
    (is (= #{"gesso.live.application-preflight.semantic-audit-test"
             "gesso.live.application-preflight.relational-definition.sequence-test"}
           (chosen "application-preflight")))
    (is (= #{"gesso.live.application-preflight.relational-definition.sequence-test"}
           (chosen "relational_definition.sequence")))
    (is (= #{} (set (filter #(clojure.string/starts-with? % "gesso.live")
                            (chosen "model")))))
    (is (= {:workers 6 :scope nil :namespace "model"}
           (parse ["--workers" "6" "--namespace" "model"])))
    (doseq [bad [["--workers" "2" "--scope" "jvm" "--namespace" "model"]
                 ["--workers" "2" "--path" "test/gesso" "--namespace" "model"]
                 ["--workers" "2" "--namespace" "model" "--inventory" "bb" "x"]
                 ["--workers" "2" "--namespace" "../model"]]]
      (is (thrown? Exception (parse bad)) (pr-str bad)))
    (doseq [bad ["../model" "model/tx" "unknown" "model..command"]]
      (is (thrown? Exception (select bad inventory)) bad))
    (let [ambiguous (assoc inventory :jobs
                           (conj (:jobs inventory)
                                 (jvm-job "demo.other.model.extra-test")))]
      (is (thrown-with-msg? Exception #"Ambiguous test namespace"
            (select "model" ambiguous)))
      (is (= (chosen "gesso.model")
             (set (map #(get-in % [:unit :name])
                       (:jobs (select "gesso.model" ambiguous)))))))))



(deftest scheduling-learns-from-validated-receipts-in-incomplete-runs
  (with-fixture
    (fn [fx]
      (let [jobs [(job "alpha" ["true"]) (job "beta" ["true"]) (job "gamma" ["true"])]
            embedded (persistent-shard-namespace!)
            shard-ns (-> (:worker embedded) meta :ns)
            prepare (ns-resolve shard-ns 'prepare-schedule)
            report-data (ns-resolve shard-ns 'report-data!)
            history (seed-schedule-history-run!
                      fx 21 jobs {"alpha" {:status :passed :duration-ms 123000}
                                  "beta" {:status :failed :duration-ms 2}})
            _ (is (= :incomplete (:overall (report-data (str history) false))))
            _ (enumerate! fx jobs)
            schedule (prepare (:project fx) (read-manifest fx)
                              [{:index 1 :workspace (str (:workspace fx)) :runtime :jvm}])]
        (is (= 123000 (get-in schedule [:estimated-ms "alpha"])))
        (is (= 2 (get-in schedule [:estimated-ms "beta"])))
        (is (= 123000 (get-in schedule [:estimated-ms "gamma"])))
        (is (= :lpt (:origin schedule))
            "Do not adopt the incomplete run as a warm-start schedule")
        (is (= :incomplete (:overall (report-data (str history) false))))))))

(deftest scheduling-budgets-confirmed-timeouts-without-inflating-unknown-jobs
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            ns (-> (:worker embedded) meta :ns)
            schedule-data (ns-resolve ns 'scheduling-data)
            root (:project fx)
            jobs [(persistent-job "hung" "shard.hung-test" [] 1800000)
                  (persistent-job "unknown" "shard.unknown-test")
                  (persistent-job "unresolved" "shard.unresolved-test")]
            run (file root ".ygg" "runs" "run-20261029-000001-history")
            historical (assoc fx :run run)]
        (.mkdirs (file root ".ygg" "runs"))
        (enumerate-persistent! historical
                               (persistent-runtime ["clojure" "-M" "-m" "shard.worker.jvm"])
                               jobs)
        (let [manifest (read-manifest historical)
              start {:format :shard/job-start :version 1
                     :inventory-sha256 (:inventory-sha256 manifest)
                     :id "hung" :runtime :jvm :worker-id "worker-a"
                     :started-at "2026-10-28T00:00:00Z" :timeout-ms 1800000}
              timeout (assoc start :format :shard/job-timeout
                                   :observed-at "2026-10-28T00:30:00Z"
                                   :elapsed-ms 1800000
                                   :reason :response-timeout :seq 1)]
          (is (.mkdir (file run "claims" "hung")))
          (spit (file run "claims" "hung" "start.edn") (pr-str start))
          (spit (file run "claims" "hung" "timeout.edn") (pr-str timeout))
          (is (.mkdir (file run "claims" "unresolved")))
          (spit (file run "schedule.edn")
                (pr-str {:format :shard/schedule :version 1
                         :inventory-sha256 (:inventory-sha256 manifest)
                         :worker-count 1 :runtimes [:jvm]
                         :queues [(mapv :id jobs)]}))
          (let [data (schedule-data root jobs)]
            (is (= :incomplete (get-in data [:history 0 :report :overall])))
            (is (= {"hung" 1} (:timeout-priorities data)))
            (is (= {"hung" 1800000 "unknown" 60000 "unresolved" 60000}
                   (:estimated data)))))))))

(deftest scheduling-timeout-floor-expires-and-observations-are-not-double-counted
  (let [embedded (persistent-shard-namespace!)
        ns (-> (:worker embedded) meta :ns)
        samples (ns-resolve ns 'recent-duration-samples)
        estimate (ns-resolve ns 'estimated-duration)
        risk (ns-resolve ns 'timeout-priorities)
        observation (ns-resolve ns 'duration-observation)
        history (fn [entries] (mapv (fn [entry] {:report {:jobs [entry]}}) entries))
        fast {:id "a" :status :passed :duration-ms 1000}
        timeout {:id "a" :status :timed-out :duration-ms 1800100
                 :timeout-evidence {:timeout-ms 1800000 :elapsed-ms 1800200}}]
    (is (nil? (observation {:status :claimed-without-result :duration-ms 900000})))
    (is (nil? (observation {:status :execution-error :duration-ms 900000})))
    (is (nil? (observation {:status :blocked :duration-ms 0})))
    (is (= {:duration-ms 1000 :timed-out? false}
           (observation {:status :failed :duration-ms 1000})))
    (is (= {:duration-ms 1800000 :timed-out? true}
           (observation {:status :timed-out :duration-ms 1800000})))
    (let [recent (get (samples (history (cons fast [timeout])) #{"a"}) "a")]
      (is (= 2 (count recent)))
      (is (= 1800200 (estimate recent)))
      (is (= {"a" 1} (risk {"a" recent}))))
    (is (= {"a" 2} (risk (samples (history [timeout fast timeout]) #{"a"}))))
    (let [recent (samples (history (concat (repeat 8 fast) [timeout])) #{"a"})]
      (is (= 1000 (estimate (get recent "a"))))
      (is (= {} (risk recent))))))

(deftest scheduling-prioritizes-timeout-risk-across-compatible-stacks
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            ns (-> (:worker embedded) meta :ns)
            preference (ns-resolve ns 'schedule-for-worker!)
            prepare (ns-resolve ns 'prepare-schedule)
            jobs (mapv #(job % ["true"]) ["ordinary" "risk-a" "risk-b" "risk-c" "long"])
            estimates {"ordinary" 10 "risk-a" 100 "risk-b" 200 "risk-c" 300 "long" 9000}
            risks {"risk-a" 1 "risk-b" 2 "risk-c" 2}]
        (enumerate! fx jobs)
        (let [manifest (read-manifest fx)
              run (:run fx)
              path (file run "schedule.edn")
              specs [{:index 1 :runtime :jvm} {:index 2 :runtime :jvm}]
              prepared (prepare (:project fx) manifest specs
                                {:history [] :estimated estimates :timeout-priorities risks})
              schedule (assoc prepared :queues [["ordinary" "risk-a" "risk-b"] ["risk-c" "long"]])]
          (is (= risks (:timeout-priorities prepared)))
          (spit path (pr-str schedule))
          (is (= ["risk-b" "risk-c" "risk-a" "ordinary" "long"]
                 (preference run manifest :jvm 1))
              "Confirmed risk outranks even a much longer ordinary job")
          (is (= ["risk-c" "risk-b" "risk-a" "long" "ordinary"]
                 (preference run manifest :jvm nil))
              "Reassigned workers without an original stack still prefer risk")
          (spit path (pr-str (dissoc schedule :timeout-priorities)))
          (is (= ["ordinary" "risk-a" "risk-b" "long" "risk-c"]
                 (preference run manifest :jvm 1))
              "Legacy schedules retain their prior ordering")
          (doseq [bad [{"unknown-job" 1} {"risk-a" 9} {"risk-a" -1} nil]]
            (spit path (pr-str (assoc schedule :timeout-priorities bad)))
            (is (thrown? Exception (preference run manifest :jvm 1)))))))))

(deftest scheduling-normalizes-queues-after-balancing
  (let [embedded (persistent-shard-namespace!)
        ns (-> (:worker embedded) meta :ns)
        normalize (ns-resolve ns 'normalize-queues)
        score (ns-resolve ns 'score-queues)
        estimates {"small" 10 "large" 9000 "risk-a" 100
                   "risk-b" 50 "tie-b" 1000 "tie-a" 1000}
        priorities {"risk-a" 1 "risk-b" 2}
        queues [["small" "risk-a" "large" "risk-b"] ["tie-b" "tie-a"] []]
        ordered (normalize queues estimates priorities)]
    (is (= [["risk-b" "risk-a" "large" "small"] ["tie-a" "tie-b"] []]
           ordered))
    (is (= (mapv frequencies queues) (mapv frequencies ordered)))
    (is (= (score queues estimates) (score ordered estimates)))
    (is (= ordered (normalize ordered estimates priorities)))))

(deftest scheduling-normalizes-warm-start-and-optimizer-output
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            ns (-> (:worker embedded) meta :ns)
            prepare (ns-resolve ns 'prepare-schedule)
            preference (ns-resolve ns 'schedule-for-worker!)
            improve (ns-resolve ns 'improve-queues)
            score (ns-resolve ns 'score-queues)
            jobs (mapv #(job % ["true"]) ["a-short" "b-long" "c-risk" "d-long"])
            estimates {"a-short" 10 "b-long" 9000 "c-risk" 100 "d-long" 9000}
            risks {"c-risk" 1}
            specs [{:index 1 :runtime :jvm}]
            warm [["a-short" "b-long" "c-risk" "d-long"]]
            history [{:report {:overall :pass}
                      :schedule {:worker-count 1 :runtimes [:jvm] :queues warm}}]
            calls (atom [])]
        (enumerate! fx jobs)
        (let [manifest (read-manifest fx)
              data {:history history :estimated estimates :timeout-priorities risks}
              expected [["c-risk" "b-long" "d-long" "a-short"]]
              ;; Simulate a legitimate optimizer permutation, without relying
              ;; on the optimizer's wall-clock search budget in this regression.
              optimized [["d-long" "a-short" "c-risk" "b-long"]]
              schedule (with-redefs-fn
                         {improve (fn [initial _ _]
                                    (swap! calls conj initial)
                                    optimized)}
                         (fn [] (prepare (:project fx) manifest specs data)))
              fresh (prepare (:project fx) manifest specs (assoc data :history []))]
          (is (= [warm] @calls))
          (is (= :warm-start (:origin schedule)))
          (is (= expected (:queues schedule)))
          (is (= expected (:queues fresh)))
          (is (= (first (score optimized estimates))
                 (:estimated-makespan-ms schedule)))
          (spit (file (:run fx) "schedule.edn") (pr-str schedule))
          (is (= (first expected)
                 (preference (:run fx) manifest :jvm 1))))))))

(deftest scheduling-inherits-transitive-dependency-priority-without-inflating-load
  (let [embedded (persistent-shard-namespace!)
        ns (-> (:worker embedded) meta :ns)
        ranks (ns-resolve ns 'dependency-priorities)
        normalize (ns-resolve ns 'normalize-queues)
        score (ns-resolve ns 'score-queues)
        jobs [(job "root" ["true"])
              (job "left" ["true"] ["root"])
              (job "right" ["true"] ["root"])
              (job "hung" ["true"] ["left" "right"])
              (job "ordinary" ["true"])]
        estimated {"root" 5 "left" 20 "right" 30 "hung" 1000 "ordinary" 2000}
        risks {"hung" 2}
        expected {"root" [2 1035] "left" [2 1020] "right" [2 1030]
                  "hung" [2 1000] "ordinary" [0 2000]}
        actual (ranks jobs estimated risks)
        queues [["ordinary" "hung" "root"] ["left" "right"]]
        ordered (normalize queues estimated risks actual)]
    (is (= expected actual))
    (is (= expected (ranks (reverse jobs) estimated risks)))
    (is (= [["root" "hung" "ordinary"] ["right" "left"]] ordered))
    (is (= (score queues estimated) (score ordered estimated)))
    (is (= {} (ranks [(first jobs)] estimated risks)))
    (is (thrown? Exception (ranks jobs (dissoc estimated "left") risks)))))

(deftest scheduling-promotes-expensive-prerequisites-across-stacks-and-runtimes
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            ns (-> (:worker embedded) meta :ns)
            prepare (ns-resolve ns 'prepare-schedule)
            preference (ns-resolve ns 'schedule-for-worker!)
            jobs [(job "cheap" ["true"])
                  (job "unrelated" ["true"])
                  (job "small" ["true"])
                  (assoc (job "expensive" ["true"] ["cheap"]) :runtime :node)]
            estimates {"cheap" 10 "unrelated" 1000 "small" 50 "expensive" 9000}
            specs [{:index 1 :runtime :jvm} {:index 2 :runtime :jvm}
                   {:index 3 :runtime :node}]]
        (enumerate-runtimes! fx jobs)
        (let [manifest (read-manifest fx)
              run (:run fx)
              path (file run "schedule.edn")
              prepared (prepare (:project fx) manifest specs
                                {:history [] :estimated estimates :timeout-priorities {}})
              schedule (assoc prepared :queues [["unrelated"] ["small" "cheap"] ["expensive"]])]
          (is (= [0 9010] (get-in prepared [:dependency-priorities "cheap"])))
          (is (= estimates (:estimated-ms prepared)))
          (spit path (pr-str schedule))
          (is (= ["cheap" "unrelated" "small"] (preference run manifest :jvm 1)))
          (is (= ["cheap" "unrelated" "small"] (preference run manifest :jvm nil)))
          (is (= ["expensive"] (preference run manifest :node 3)))
          (spit path (pr-str (assoc-in schedule [:dependency-priorities "cheap"] [0 1])))
          (is (thrown? Exception (preference run manifest :jvm 1)))
          (spit path (pr-str (dissoc schedule :dependency-priorities)))
          (is (= ["unrelated" "small" "cheap"] (preference run manifest :jvm 1))))))))

(deftest scheduling-prerequisite-priority-still-requires-successful-receipts
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            ns (-> (:worker embedded) meta :ns)
            prepare (ns-resolve ns 'prepare-schedule)
            jobs [(job "a-dependent" ["bash" "-c" "touch forbidden"] ["z-parent"])
                  (job "m-ordinary" ["true"])
                  (job "z-parent" ["false"])]
            estimates {"a-dependent" 9000 "m-ordinary" 1000 "z-parent" 10}]
        (enumerate! fx jobs)
        (let [manifest (read-manifest fx)
              schedule (prepare (:project fx) manifest [{:index 1 :runtime :jvm}]
                                {:history [] :estimated estimates
                                 :timeout-priorities {"a-dependent" 1}})]
          (spit (file (:run fx) "schedule.edn") (pr-str schedule))
          (let [r (worker fx)
                statuses (into {} (map (juxt :id :status) (vals (results fx))))]
            (is (= 0 (:exit r)) (:out r))
            (is (= {"a-dependent" :blocked "z-parent" :failed "m-ordinary" :passed}
                   statuses))
            (is (not (exists? (file (:workspace fx) "forbidden"))))
            (is (= ["z-parent" "m-ordinary"]
                   (mapv second (re-seq #"(?m)^SHARD JOB START (\S+) " (:out r)))))))))))

(defn- simulate-independent-dispatch
  "Deterministic event simulation of worker preferences and exclusive claims.
  All jobs are independent, all workers admitted at t=0, and timeouts occupy
  their estimate but do not abort the simulation. Not a worker recovery test."
  [preferences estimates]
  (loop [remaining (set (keys estimates))
         available (vec (repeat (count preferences) 0))
         starts {}]
    (if (empty? remaining)
      {:starts starts :makespan-ms (apply max available)}
      (let [worker (first (sort-by (fn [i] [(available i) i])
                                  (range (count preferences))))
            id (first (filter remaining (preferences worker)))
            start (available worker)]
        (when-not id
          (throw (ex-info "Fixture has no eligible remaining job" {:worker worker})))
        (recur (disj remaining id)
               (update available worker + (estimates id))
               (assoc starts id start))))))

(deftest scheduling-representative-541-job-timeout-workload
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            ns (-> (:worker embedded) meta :ns)
            history-reader (ns-resolve ns 'recent-run-data)
            schedule-data (ns-resolve ns 'scheduling-data)
            worker-specs (ns-resolve ns 'worker-specs)
            prepare (ns-resolve ns 'prepare-schedule)
            preference (ns-resolve ns 'schedule-for-worker!)
            score (ns-resolve ns 'score-queues)
            valid? (ns-resolve ns 'valid-queues?)
            hung "hung"
            ordinary (into {}
                           (concat [["expensive-0" 932000]
                                    ["expensive-1" 318000]
                                    ["expensive-2" 312000]
                                    ["expensive-3" 310000]
                                    ["expensive-4" 290000]]
                                   (for [i (range 535)]
                                     [(format "ordinary-%03d" i)
                                      (+ 10000 (mod (* i 7919) 30000))])))
            estimates (assoc ordinary hung 1800000)
            jobs (mapv (fn [id] (assoc (job id ["true"]) :timeout-ms 1800000))
                       (sort (keys estimates)))
            ;; Synthetic, report-shaped history. Separate disk-backed
            ;; regressions exercise validation of timeout and result records.
            completed (mapv (fn [[id ms]]
                              {:id id :status (if (= id "expensive-2") :failed :passed)
                               :duration-ms ms})
                            (sort-by key ordinary))
            timeout {:id hung :status :claimed-without-result
                     :execution-outcome :timed-out
                     :timeout-evidence {:timeout-ms 1800000 :elapsed-ms 1800000}}
            report {:overall :incomplete :jobs (conj completed timeout)}
            history [{:report report} {:report report}]
            clones (mapv (fn [i] {:mountpoint (str (file (:base fx) (str "clone-" i)))})
                         (range 6))]
        (enumerate! fx jobs)
        (let [manifest (read-manifest fx)
              data (with-redefs-fn {history-reader (fn [_] history)}
                     (fn [] (schedule-data (:project fx) (:jobs manifest))))
              specs (worker-specs clones (:jobs manifest) (:estimated data))
              schedule (prepare (:project fx) manifest specs data)
              path (file (:run fx) "schedule.edn")
              prefs (fn []
                      (mapv #(preference (:run fx) manifest :jvm %)
                            (range 1 7)))
              lower-bound (quot (+ 5 (reduce + (vals estimates))) 6)]
          (is (= 541 (count jobs)))
          (is (= estimates (:estimated data)))
          (is (= {hung 2} (:timeout-priorities data)))
          (is (= :lpt (:origin schedule)))
          (is (= 6 (count (:queues schedule))))
          (is (valid? (:queues schedule) specs (:jobs manifest)))
          (is (= (first (score (:queues schedule) estimates))
                 (:estimated-makespan-ms schedule)))
          (is (<= lower-bound (:estimated-makespan-ms schedule)
                  (+ lower-bound 40000)))
          (doseq [queue (:queues schedule)]
            (is (= queue (vec (sort-by (fn [id]
                                        [(- (get (:timeout-priorities schedule) id 0))
                                         (- (estimates id)) id])
                                      queue)))))
          (spit path (pr-str schedule))
          (let [preferred (prefs)
                modeled (simulate-independent-dispatch preferred estimates)]
            (is (every? #(= hung (first %)) preferred))
            (is (every? #(= (frequencies (keys estimates)) (frequencies %))
                        preferred))
            (is (= 0 (get-in modeled [:starts hung])))
            (is (= (set (keys estimates)) (set (keys (:starts modeled)))))
            (is (<= lower-bound (:makespan-ms modeled)
                    (+ lower-bound 40000)))
            ;; A deliberately tail-loaded legacy order uses identical
            ;; allocations and durations. Only the dispatch preference differs.
            (let [legacy (-> schedule
                             (dissoc :timeout-priorities :dependency-priorities)
                             (update :queues
                                     (fn [queues]
                                       (mapv (fn [queue]
                                               (if (some #{hung} queue)
                                                 (conj (vec (remove #{hung} queue)) hung)
                                                 queue))
                                             queues))))]
              (spit path (pr-str legacy))
              (let [old (simulate-independent-dispatch (prefs) estimates)]
                (is (pos? (get-in old [:starts hung])))
                (is (= (set (keys estimates)) (set (keys (:starts old)))))))))))))

(defn- with-termination-fixture [f]
  (with-fixture
    (fn [fx]
      (require 'shard.runtime.jvm-session)
      (let [dir (.toPath (file (:base fx) "termination-control"))
            _ (Files/createDirectory dir attrs)
            channel (java.nio.channels.SocketChannel/open)
            listener (java.nio.channels.ServerSocketChannel/open)
            process (.start (ProcessBuilder. ^java.util.List ["sleep" "30"]))
            session {:identity {:session-id "termination-fixture"
                                :worker-id "test-worker"}
                     :phase (atom :active)
                     :termination (atom {:status :pending})
                     :process-termination (atom nil)
                     :admitted? false :process process
                     :channel channel :listener listener :socket-dir dir}]
        (try
          (f session)
          (finally
            (.close channel)
            (.close listener)
            (when (.isAlive process)
              (.destroyForcibly process)
              (.waitFor process 5 TimeUnit/SECONDS))))))))

(deftest verified-termination-requires-process-and-transport-cleanup
  (with-termination-fixture
    (fn [session]
      (let [runtime-ns (find-ns 'shard.runtime.jvm-session)
            cleanup (ns-resolve runtime-ns 'cleanup-socket!)
            stop-child (ns-resolve runtime-ns 'stop-child!)
            poison-after (ns-resolve runtime-ns 'poison-after-failure!)
            abort (ns-resolve runtime-ns 'abort!)
            evidence (ns-resolve runtime-ns 'termination-evidence)
            original (ex-info "Original response timeout" {:reason :response-timeout})
            refusal (ex-info "Cannot remove control directory" {:reason :test-cleanup})]
        (is (nil? (evidence session)))
        (let [error (try
                      (with-redefs-fn {cleanup (fn [_] (throw refusal))}
                        (fn [] (poison-after session original)))
                      nil
                      (catch Throwable t t))]
          (is (identical? refusal error))
          (is (some #(identical? original %) (.getSuppressed ^Throwable error))))
        (is (= :poisoned @(:phase session)))
        (is (not (.isAlive ^Process (:process session))))
        (is (= :unverified (:status @(:termination session))))
        (is (nil? (evidence session)))
        (is (some? @(:process-termination session)))
        (is (not (.isOpen ^java.nio.channels.SocketChannel (:channel session))))
        (is (not (.isOpen ^java.nio.channels.ServerSocketChannel (:listener session))))
        (with-redefs-fn
          {stop-child (fn [& _] (throw (ex-info "Must not signal extinct group" {})))}
          (fn []
            (abort session)
            (let [proof (evidence session)]
              (is (= :verified (:status proof)))
              (is (= :test-child (:scope proof)))
              (is (= "termination-fixture" (:session-id proof)))
              (is (not (Files/exists (:socket-dir session) no-follow)))
              (abort session)
              (is (= proof (evidence session))))))))))

(deftest dead-wrapper-with-unverified-live-group-refuses-signalling
  (with-termination-fixture
    (fn [session]
      (let [runtime-ns (find-ns 'shard.runtime.jvm-session)
            members (ns-resolve runtime-ns 'group-members!)
            signal (ns-resolve runtime-ns 'signal-group!)
            abort (ns-resolve runtime-ns 'abort!)
            evidence (ns-resolve runtime-ns 'termination-evidence)
            process (:process session)
            admitted (assoc session :admitted? true :process-group (.pid ^Process process))
            signals (atom [])]
        (.destroyForcibly ^Process process)
        (is (.waitFor ^Process process 5 TimeUnit/SECONDS))
        (with-redefs-fn
          {members (fn [_] [{:pid 12345}])
           signal (fn [& args] (swap! signals conj args))}
          (fn []
            (is (thrown? Exception (abort admitted)))))
        (is (= [] @signals))
        (is (= :poisoned @(:phase admitted)))
        (is (= :unverified (:status @(:termination admitted))))
        (is (nil? (evidence admitted)))
        (is (nil? @(:process-termination admitted)))))))

(deftest replacement-jvm-admission-requires-owned-verified-termination
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            ns (-> (:worker embedded) meta :ns)
            vars (owned-session-vars embedded)
            replace-session (ns-resolve ns 'replace-owned-jvm-session!)
            source-revision (ns-resolve ns 'source-revision!)
            active @(:active vars)
            interrupted @(ns-resolve ns 'worker-interrupted?)
            head (apply str (repeat 40 "a"))
            old-id "old-worker"
            identity {:worker-id old-id :session-id "old-session"
                      :runtime-fingerprint (apply str (repeat 64 "b"))}
            proof (merge identity {:status :verified :mode :forced
                                   :scope :admitted-process-group
                                   :pid 12345 :process-group 12345})
            previous {:identity identity :phase (atom :poisoned)
                      :admitted? true :process-group 12345
                      :termination (atom proof)}
            launches (atom [])
            aborted (atom [])
            action (atom :success)
            revision (atom head)
            runtime (owned-persistent-runtime! fx)]
        (enumerate-persistent! fx runtime [(persistent-job "a" "shard.replacement-test")])
        (let [manifest (read-manifest fx)
              replace! #(replace-session (:run fx) (:workspace fx) manifest
                                         :jvm previous old-id head)]
          (try
            (reset! active previous)
            (with-redefs-fn
              {(:preflight embedded) (fn [_] true)
               source-revision (fn [_] @revision)
               (:start vars)
               (fn [opts]
                 (swap! launches conj opts)
                 (case @action
                   :fail (throw (ex-info "Replacement launch refused" {}))
                   :interrupt (reset! interrupted true)
                   nil)
                 {:admitted? true :phase (atom :active)
                  :identity {:worker-id (:worker-id opts)
                             :session-id "new-session"
                             :runtime-fingerprint (:runtime-fingerprint opts)}})
               (:abort vars)
               (fn [session]
                 (swap! aborted conj session)
                 (reset! (:phase session) :poisoned))}
              (fn []
                (doseq [bad [nil
                             (assoc proof :scope :test-child)
                             (assoc proof :worker-id "wrong")
                             (assoc proof :pid 54321)]]
                  (reset! (:termination previous) bad)
                  (is (thrown? Exception (replace!)))
                  (is (identical? previous @active)))
                (reset! (:termination previous) proof)
                (reset! (:phase previous) :active)
                (is (thrown? Exception (replace!)))
                (reset! (:phase previous) :poisoned)
                (reset! revision (apply str (repeat 40 "c")))
                (is (thrown? Exception (replace!)))
                (reset! revision head)
                (reset! interrupted true)
                (is (thrown? Exception (replace!)))
                (reset! interrupted false)
                (is (empty? @launches))
                (reset! action :fail)
                (is (thrown? Exception (replace!)))
                (is (identical? previous @active))
                (reset! action :interrupt)
                (is (thrown? Exception (replace!)))
                (is (= 1 (count @aborted)))
                (is (identical? (first @aborted) @active))
                (reset! interrupted false)
                (reset! active previous)
                (reset! action :success)
                (let [{:keys [session worker-id worker-env]} (replace!)
                      opts (last @launches)]
                  (is (identical? session @active))
                  (is (not= old-id worker-id))
                  (is (= worker-id (:worker-id opts)))
                  (is (= worker-env (get-in opts [:admission :worker-env])))
                  (is (str/ends-with? (get worker-env "SHARD_WORKER_ENV_ROOT") worker-id))
                  (is (str/ends-with? (:stdout-file opts)
                                      (str "jvm-" worker-id ".stdout.log")))
                  (is (= 3 (count (distinct (map :worker-id @launches)))))
                  (is (= 3 (count (distinct (map :control-dir @launches)))))
                  (is (empty? (claimed-ids fx)))
                  (is (empty? (results fx))))))
            (finally
              (reset! active nil)
              (reset! interrupted false))))))))

(deftest owned-worker-recovers-confirmed-timeout-without-retrying-claim
  (doseq [mode [:continue :last-job :refused-replacement :unverified]]
    (with-fixture
      (fn [fx]
        (let [embedded (persistent-shard-namespace!)
              ns (-> (:worker embedded) meta :ns)
              vars (owned-session-vars embedded)
              source-revision (ns-resolve ns 'source-revision!)
              active @(:active vars)
              launches (atom [])
              dispatched (atom [])
              closed (atom [])
              jobs (cond-> [(persistent-job "a-hung" "shard.hung-test" [] 1)
                            (persistent-job "b-dependent" "shard.blocked-test" ["a-hung"] 1000)]
                     (not= mode :last-job)
                     (conj (persistent-job "c-independent" "shard.independent-test")))]
          (enumerate-persistent! fx (owned-persistent-runtime! fx) jobs)
          (try
            (let [outcome
                  (try
                    (with-redefs-fn
                      {(:preflight embedded) (fn [_] true)
                       source-revision (fn [_] (apply str (repeat 40 "a")))
                       (:start vars)
                       (fn [opts]
                         (let [n (inc (count @launches))
                               identity {:worker-id (:worker-id opts)
                                         :session-id (str "session-" n)
                                         :runtime-fingerprint (:runtime-fingerprint opts)}]
                           (swap! launches conj opts)
                           (when (and (= n 2) (= mode :refused-replacement))
                             (throw (ex-info "Replacement refused" {})))
                           {:identity identity :admitted? true
                            :process-group (+ 12300 n)
                            :phase (atom :active) :termination (atom nil)}))
                       (:run vars)
                       (fn [session id _ _]
                         (swap! dispatched conj [id (get-in session [:identity :worker-id])])
                         (if (= id "a-hung")
                           (do
                             (Thread/sleep 10)
                             (reset! (:phase session) :poisoned)
                             (when-not (= mode :unverified)
                               (reset! (:termination session)
                                       (merge (:identity session)
                                              {:status :verified :mode :forced
                                               :scope :admitted-process-group
                                               :pid (:process-group session)
                                               :process-group (:process-group session)})))
                             (throw (ex-info "Confirmed response deadline"
                                             {:shard.runtime.jvm-session/reason :response-timeout
                                              :type :run :seq 1})))
                           {:type :result :status :passed}))
                       (:stop vars)
                       (fn [session]
                         (swap! closed conj [:stop (get-in session [:identity :worker-id])])
                         (reset! (:phase session) :stopped))
                       (:abort vars)
                       (fn [session]
                         (swap! closed conj [:abort (get-in session [:identity :worker-id])]))}
                      (fn []
                        ((:worker embedded) (str (:run fx)) (str (:workspace fx))
                         "jvm" 0 nil)))
                    :finished
                    (catch Exception _ :threw))
                  old-id (:worker-id (first @launches))
                  next-id (:worker-id (second @launches))
                  receipts (into {} (map (juxt :id identity) (vals (results fx))))
                  r (:edn (report fx))]
              (is (= (if (#{:unverified :refused-replacement} mode) :threw :finished)
                     outcome) (str mode))
              (is (= (if (#{:continue :refused-replacement} mode) 2 1)
                     (count @launches)))
              (is (= (if (= mode :continue)
                       [["a-hung" old-id] ["c-independent" next-id]]
                       [["a-hung" old-id]])
                     @dispatched))
              (is (= (if (= mode :continue)
                       [[:stop next-id]]
                       [[:abort old-id]])
                     @closed))
              (if (= mode :unverified)
                (do (is (empty? receipts))
                    (is (= :incomplete (:overall r))))
                (do
                  (is (= :timed-out (get-in receipts ["a-hung" :status])))
                  (is (= old-id (get-in receipts ["a-hung" :worker-id])))
                  (is (= :blocked (get-in receipts ["b-dependent" :status])))
                  (is (= ["a-hung"] (get-in receipts ["b-dependent" :blocked-by])))
                  (is (= (if (= mode :refused-replacement) :incomplete :fail)
                         (:overall r)))
                  (when (= mode :continue)
                    (is (= :passed (get-in receipts ["c-independent" :status])))
                    (is (= next-id (get-in receipts ["c-independent" :worker-id])))
                    (is (not= old-id next-id)))
                  (when (= mode :refused-replacement)
                    (is (contains? (claimed-ids fx) "c-independent"))
                    (is (nil? (get receipts "c-independent"))))))
              (is (nil? @active)))
            (finally (reset! active nil))))))))

(deftest coordinator-distinguishes-recovered-timeout-from-fatal-worker-exit
  ;; Exercise the actual coordinator polling and cancellation path with
  ;; bounded child processes and immutable receipt fixtures. No ZFS or
  ;; native JVM launch is involved in this particular regression.
  (doseq [fatal? [false true]]
    (with-fixture
      (fn [fx]
        (let [embedded (persistent-shard-namespace!)
              ns (-> (:worker embedded) meta :ns)
              execute (ns-resolve ns 'execute-workers!)
              launch (ns-resolve ns 'start-worker!)
              read-results (ns-resolve ns 'read-results!)
              real-read @read-results
              script (ns-resolve ns 'script-command!)
              root (:run fx)
              release (file (:base fx) "release-sibling")
              old-id "11111111-1111-4111-8111-111111111111"
              replacement-id "22222222-2222-4222-8222-222222222222"
              children (atom [])
              seen (atom [])
              jobs [(persistent-job "a-timeout" "shard.timeout-test" [] 1000)
                    (persistent-job "b-recovered" "shard.recovered-test")
                    (persistent-job "c-sibling" "shard.sibling-test")]
              clones [{:mountpoint (str (:workspace fx))}
                      {:mountpoint (str (file (:base fx) "clone-2"))}]]
          (enumerate-persistent! fx (persistent-runtime ["clojure" "-M" "-m" "shard.worker.jvm"]) jobs)
          (let [manifest (read-manifest fx)
                estimated (zipmap (map :id jobs) (repeat 1000))]
            (spit (file root "schedule.edn")
                  (pr-str {:estimated-ms estimated}))
            (seed-explain-result! fx "a-timeout" :timed-out "confirmed response timeout")
            (seed-explain-result! fx "b-recovered" :passed "replacement completed")
            (doseq [[id owner] [["a-timeout" old-id] ["b-recovered" replacement-id]]]
              (let [path (file root "results" (str id ".edn"))
                    receipt (assoc (edn/read-string (slurp path)) :worker-id owner)]
                (spit path (pr-str receipt))
                (doseq [suffix [".stdout.log" ".stderr.log"]]
                  (spit (file root "logs" (str "jvm-" owner suffix)) "session diagnostic"))))
            (let [start {:format :shard/job-start :version 1
                         :inventory-sha256 (:inventory-sha256 manifest)
                         :id "a-timeout" :runtime :jvm :worker-id old-id
                         :started-at "2026-10-28T00:00:00Z" :timeout-ms 1000}
                  timeout (assoc start :format :shard/job-timeout
                                       :reason :response-timeout :seq 1
                                       :observed-at "2026-10-28T00:00:01Z"
                                       :elapsed-ms 1000)]
              (spit (file root "claims" "a-timeout" "start.edn") (pr-str start))
              (spit (file root "claims" "a-timeout" "timeout.edn") (pr-str timeout)))
            (try
              (let [outcome
                    (try
                      (with-redefs-fn
                        {script (fn [] ["unused"])
                         launch
                         (fn [_ _ workspace runtime index _ & [phase]]
                           (let [argv (if (= 1 index)
                                        ["sh" "-c" (if fatal? "exit 7" "exit 0")]
                                        ["sh" "-c"
                                         "i=0; while [ ! -f \"$1\" ]; do i=$((i+1)); [ $i -lt 200 ] || exit 9; sleep 0.05; done"
                                         "sh" (str release)])
                                 process (.start (ProcessBuilder. ^java.util.List argv))
                                 child {:index index :runtime runtime
                                        :phase (or phase 0) :workspace workspace
                                        :log (file root (str "worker-" index ".log"))
                                        :process process}]
                             (swap! children conj child)
                             child))
                         read-results
                         (fn [run m]
                           (when (and (not fatal?) (not (exists? release)))
                             (let [sibling (:process (second @children))]
                               (swap! seen conj (.isAlive ^Process sibling))
                               (seed-explain-result! fx "c-sibling" :passed "sibling completed")
                               (spit release "continue")))
                           (real-read run m))}
                        (fn [] (execute root clones manifest nil)))
                      (catch clojure.lang.ExceptionInfo e e))
                    summary (:edn (report fx))]
                (is (= 2 (count @children)))
                (is (every? #(not (.isAlive ^Process (:process %))) @children))
                (if fatal?
                  (do
                    (is (instance? clojure.lang.ExceptionInfo outcome))
                    (is (= :fatal-exit
                           (get-in (ex-data outcome) [:fatal-workers 0 :worker-outcome])))
                    (is (= 7 (get-in (ex-data outcome) [:fatal-workers 0 :exit])))
                    (is (empty? @seen))
                    (is (not (exists? release)))
                    (is (= :incomplete (:overall summary))))
                  (do
                    (is (= [:normal-exit :normal-exit] (mapv :worker-outcome outcome)))
                    (is (= [true] @seen) "Sibling must survive the recovered timeout")
                    (is (= :fail (:overall summary)))
                    (is (= 3 (:completed summary)))
                    (is (= 1 (get-in summary [:counts :timed-out])))
                    (is (= 2 (get-in summary [:counts :passed])))
                    (is (= ["logs/jvm-11111111-1111-4111-8111-111111111111.stderr.log"
                            "logs/jvm-11111111-1111-4111-8111-111111111111.stdout.log"]
                           (:session-diagnostic-logs
                            (first (filter #(= "a-timeout" (:id %)) (:jobs summary)))))))))
              (finally
                (doseq [{:keys [process]} @children]
                  (when (.isAlive ^Process process)
                    (.destroyForcibly ^Process process)
                    (.waitFor ^Process process 5 TimeUnit/SECONDS)))))))))))

(deftest persistent-command-cancellation-wakes-long-deadline
  (let [cp (not-empty (System/getenv "SHARD_TEST_JVM_CLASSPATH"))
        require-native? (= "1" (System/getenv "SHARD_TEST_REQUIRE_JVM"))]
    (cond
      cp
      (with-fixture
        (fn [fx]
          (let [src (file (:base fx) "cancel-src")
                classpath (str cp java.io.File/pathSeparator
                               (.getCanonicalPath (file (System/getProperty "user.dir") "src"))
                               java.io.File/pathSeparator (.getCanonicalPath src))
                runtime (persistent-runtime (persistent-java-command classpath))
                embedded (persistent-shard-namespace!)
                vars (owned-session-vars embedded)
                cancel (requiring-resolve 'shard.runtime.jvm-session/request-cancellation!)
                proof (requiring-resolve 'shard.runtime.jvm-session/termination-evidence)
                session (atom nil)
                answer (promise)
                thread (atom nil)]
            (.mkdirs src)
            (persistent-fixture-ns! src "shard.cancel-test"
                                    "(deftest waiting (Thread/sleep 60000) (is true))")
            (try
              (reset! session (persistent-session! fx (:session-command runtime)
                                                    (persistent-fingerprint embedded runtime)
                                                    "cancel.1"))
              (reset! thread
                      (doto (Thread. (fn []
                                       (deliver answer
                                                (try
                                                  ((:run vars) @session "a" "shard.cancel-test" 1800000)
                                                  (catch Throwable t t)))))
                        (.setDaemon true)
                        (.start)))
              ;; The command thread holds the session lock; cancellation must
              ;; not wait behind the thirty-minute command deadline.
              (let [deadline (+ (System/nanoTime) 5000000000)]
                (loop []
                  (when (and (not= "TIMED_WAITING" (str (.getState ^Thread @thread)))
                             (< (System/nanoTime) deadline))
                    (Thread/sleep 10)
                    (recur))))
              (is (= "TIMED_WAITING" (str (.getState ^Thread @thread))))
              (cancel @session)
              (let [outcome (deref answer 10000 ::timeout)]
                (is (= :cancelled (:shard.runtime.jvm-session/reason (ex-data outcome))))
                (is (= :verified (:status (proof @session))))
                (is (not (.isAlive ^Process (:process @session)))))
              (finally
                (when @session
                  ((:abort vars) @session))
                (when @thread (.join ^Thread @thread 1000)))))))
      require-native? (is false "Missing mandatory JVM cancellation fixture classpath")
      :else (println "SKIP persistent-command-cancellation-wakes-long-deadline"))))

(deftest idle-persistent-worker-diagnostics-require-bound-termination-evidence
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            ns (-> (:worker embedded) meta :ns)
            publish-idle (ns-resolve ns 'publish-idle-session-termination!)
            runtime (persistent-runtime ["clojure" "-M" "-m" "shard.worker.jvm"])
            id "33333333-3333-4333-8333-333333333333"
            identity {:worker-id id :session-id "idle-session"
                      :runtime-fingerprint (apply str (repeat 64 "a"))}
            session {:identity identity :admitted? true
                     :completed-job-ids (atom #{})
                     :termination (atom (merge identity
                                                {:status :verified :mode :orderly
                                                 :scope :admitted-process-group
                                                 :exit-code 0
                                                 :verified-at "2026-10-28T00:00:01Z"}))}]
        (enumerate-persistent! fx runtime [(persistent-job "a" "shard.a-test")])
        (seed-explain-result! fx "a" :passed "other worker completed")
        (let [run (:run fx)
              manifest (read-manifest fx)
              stage (file run "shard-persistent-runtime" id)
              marker (file stage "idle-termination.edn")]
          (.mkdirs stage)
          (spit (file run "logs" (str "jvm-" id ".stdout.log")) "idle diagnostics")
          (is (nil? (:edn (report fx))) "An unexplained session log is rejected")
          (publish-idle run manifest :jvm session)
          (is (= :pass (get-in (report fx) [:edn :overall])))
          (is (thrown? Exception (publish-idle run manifest :jvm session))
              "Termination evidence must not be overwritten")
          (let [original (edn/read-string (slurp marker))]
            (spit marker (pr-str (assoc original :inventory-sha256 "wrong")))
            (is (nil? (:edn (report fx))))))))))

(deftest persistent-terminal-timeout-requires-confirmed-observation
  (with-fixture
    (fn [fx]
      (enumerate-persistent! fx
                             (persistent-runtime ["clojure" "-M" "-m" "shard.worker.jvm"])
                             [(persistent-job "a" "shard.a-test" [] 1000)])
      (seed-explain-result! fx "a" :timed-out "missing timeout observation")
      (is (nil? (:edn (report fx))))
      (let [run (:run fx)
            manifest (read-manifest fx)
            start {:format :shard/job-start :version 1
                   :inventory-sha256 (:inventory-sha256 manifest)
                   :id "a" :runtime :jvm :worker-id "report-test-worker"
                   :started-at "2026-10-28T00:00:00Z" :timeout-ms 1000}
            timeout (assoc start :format :shard/job-timeout
                                 :reason :response-timeout :seq 1
                                 :observed-at "2026-10-28T00:00:01Z"
                                 :elapsed-ms 1000)]
        (spit (file run "claims" "a" "start.edn") (pr-str start))
        (spit (file run "claims" "a" "timeout.edn") (pr-str timeout))
        (is (= :fail (get-in (report fx) [:edn :overall])))))))

(deftest live-report-reconciles-only-required-missing-predecessors
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            ns (-> (:worker embedded) meta :ns)
            read-results (ns-resolve ns 'read-results!)
            report-data (ns-resolve ns 'report-data!)
            jobs [(job "a-parent" ["true"])
                  (job "b-middle" ["true"] ["a-parent"])
                  (job "c-child" ["true"] ["b-middle"])
                  (job "d-unrelated" ["true"])]]
        (enumerate! fx jobs)
        (doseq [{:keys [id]} jobs]
          (seed-explain-result! fx id :passed "completed"))
        (let [run (:run fx)
              manifest (read-manifest fx)
              actual (read-results run manifest)
              observe #(with-redefs-fn
                        {read-results (fn [& _] {"c-child" (actual "c-child")})}
                        (fn [] (report-data (str run) false)))
              r (observe)]
          (is (= :incomplete (:overall r)))
          (is (= 3 (:completed r)))
          (is (= {"a-parent" :passed "b-middle" :passed "c-child" :passed
                  "d-unrelated" :claimed-without-result}
                 (into {} (map (juxt :id :status) (:jobs r)))))
          (is (.delete (file run "results" "a-parent.edn")))
          (is (thrown? Exception (observe))
              "A truly missing prerequisite receipt is still invalid"))))))

(deftest live-report-allows-disappearing-publication-temporary-only
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            ns (-> (:worker embedded) meta :ns)
            entries (ns-resolve ns 'safe-entries!)
            scan (ns-resolve ns 'scan-artifacts!)
            real-entries @entries
            run (:run fx)
            results-dir (file run "results")
            temp (file results-dir ".a.11111111-1111-4111-8111-111111111111.tmp")]
        (enumerate! fx [(job "a" ["true"])])
        (spit temp "temporary")
        (let [r (with-redefs-fn
                  {entries (fn [dir]
                             (let [listing (real-entries dir)]
                               (when (= (.getCanonicalPath results-dir)
                                        (.getCanonicalPath (file dir)))
                                 (is (.delete temp)))
                               listing))}
                  (fn [] (scan run #{"a"})))]
          (is (= [] (:unpublished r))))
        (is (.mkdir temp))
        (is (thrown? Exception (scan run #{"a"}))
            "An existing non-regular temporary entry remains invalid")))))

(deftest coordinator-shutdown-shares-one-grace-deadline-across-workers
  (let [embedded (persistent-shard-namespace!)
        ns (-> (:worker embedded) meta :ns)
        terminate (ns-resolve ns 'terminate-workers!)
        wait-until (ns-resolve ns 'wait-worker-until!)
        real-wait @wait-until
        children (atom [])
        waits (atom [])]
    (try
      ;; Real TERM-resistant children; readiness establishes the handler
      ;; before any signal. No ZFS, JVM runtime or sandbox is needed.
      (dotimes [i 3]
        (let [argv ["python3" "-c"
                    "import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); print('ready',flush=True); time.sleep(60)"]
              process (.start (ProcessBuilder. ^java.util.List argv))]
          (swap! children conj {:index (inc i) :runtime :jvm :phase 0 :process process})
          (with-open [reader (io/reader (.getInputStream process))]
            (is (= "ready" (.readLine reader))))))
      (with-redefs-fn
        {wait-until (fn [process deadline]
                      (let [result (real-wait process deadline)]
                        (swap! waits conj {:process process :deadline deadline :exited? result})
                        result))}
        (fn [] (terminate @children 150 3000)))
      (is (= 6 (count @waits)))
      (let [[grace forced] (split-at 3 @waits)]
        (is (= 1 (count (distinct (map :deadline grace))))
            "All workers receive the same graceful shutdown deadline")
        (is (= 1 (count (distinct (map :deadline forced))))
            "All surviving workers receive the same forced shutdown deadline")
        (is (< (:deadline (first grace)) (:deadline (first forced))))
        (is (every? (comp not :exited?) grace))
        (is (every? :exited? forced)))
      (is (every? #(not (.isAlive ^Process (:process %))) @children))
      (finally
        (doseq [{:keys [^Process process]} @children]
          (when (.isAlive process)
            (.destroyForcibly process)
            (.waitFor process 5 TimeUnit/SECONDS)))))))

(deftest adaptive-timeout-cli-parses-and-validates-options
  (let [embedded (persistent-shard-namespace!)
        ns (-> (:worker embedded) meta :ns)
        parse (ns-resolve ns 'parse-run-options!)]
    (is (= {:workers 6 :scope nil} (parse ["--workers" "6"])))
    (is (= {:workers 6 :scope "jvm" :hard-timeout-ms 900000
            :soft-timeout-ms 300000 :timeout-factor 2M}
           (parse ["--timeout" "15m" "--workers" "6" "--scope" "jvm"
                   "--soft-timeout" "5m"])))
    (is (= {:workers 1 :scope nil :namespace "model"
            :soft-timeout-ms 300000 :timeout-factor 2.5M}
           (parse ["--timeout-factor" "2.5" "--namespace" "model"
                   "--soft-timeout" "5m" "--workers" "1"])))
    (is (= {:workers 2 :inventory-command ["inventory" "--timeout" "literal"]
            :hard-timeout-ms 900000}
           (parse ["--workers" "2" "--timeout" "15m" "--inventory"
                   "inventory" "--timeout" "literal"])))
    (doseq [args [["--timeout"] ["--timeout" "0s"]
                  ["--timeout" "5"] ["--timeout" "25h"]
                  ["--timeout" "5m" "--timeout" "6m"]
                  ["--soft-timeout" "5m" "--soft-timeout" "6m"]
                  ["--timeout-factor" "2"]
                  ["--timeout-factor" "NaN" "--soft-timeout" "5m"]
                  ["--timeout-factor" "1" "--soft-timeout" "5m"]
                  ["--timeout-factor" "2" "--timeout-factor" "3" "--soft-timeout" "5m"]
                  ["--scope" "jvm" "--namespace" "model" "--timeout" "5m"]]]
      (is (thrown? Exception (parse (into ["--workers" "1"] args))) (pr-str args)))))

(deftest hard-timeout-override-is-bound-to-validated-inventory
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            n (-> (:worker embedded) meta :ns)
            discover (ns-resolve n 'run-inventory!)
            prepare (ns-resolve n 'prepare-run-plan!)
            manifest! (ns-resolve n 'inventory-manifest!)
            publish (ns-resolve n 'publish!)
            read-manifest (ns-resolve n 'read-manifest!)
            job-a (assoc (job "a" ["true"]) :timeout-ms 2000)
            job-b (assoc (job "b" ["true"] ["a"]) :timeout-ms 3000)
            input {:jobs [job-a job-b]}
            root (:project fx)
            opts {:workers 1 :inventory-command ["fixture"]}
            head (apply str (repeat 40 "a"))
            prepare-input (fn [inventory options]
                            (with-redefs-fn {discover (fn [& _] inventory)}
                              (fn [] (prepare root head options false))))
            original (prepare-input input opts)
            overridden (prepare-input input (assoc opts :hard-timeout-ms 2500))
            status {:snapshot-guid "test-snapshot"}
            original-manifest (manifest! root head status (:inventory original))
            effective-manifest (manifest! root head status (:inventory overridden))]
        (is (= input (:inventory original)))
        (is (not (contains? original :hard-timeout-override-ms)))
        (is (= {"a" 2000 "b" 3000} (:declared-timeouts-ms overridden)))
        (is (= 2500 (:hard-timeout-override-ms overridden)))
        (is (= [2500 2500] (mapv :timeout-ms (:jobs effective-manifest))))
        (is (= (mapv #(dissoc % :timeout-ms) (:jobs original-manifest))
               (mapv #(dissoc % :timeout-ms) (:jobs effective-manifest))))
        (is (not= (:inventory-sha256 original-manifest)
                  (:inventory-sha256 effective-manifest)))
        (publish (:run fx) effective-manifest)
        (is (= effective-manifest (read-manifest (:run fx))))
        (doseq [invalid [nil 0 -1 86400001 "15m"]]
          (is (thrown? Exception
                       (prepare-input input (assoc opts :hard-timeout-ms invalid)))))
        (is (thrown? Exception
                     (prepare-input {:jobs [(dissoc job-a :timeout-ms)]}
                                    (assoc opts :hard-timeout-ms 2500))))
        (is (= [9000 9000]
               (mapv :timeout-ms
                     (get-in (prepare-input input (assoc opts :hard-timeout-ms 9000))
                             [:inventory :jobs]))))
        (is (= [1 1]
               (mapv :timeout-ms
                     (get-in (prepare-input input (assoc opts :hard-timeout-ms 1))
                             [:inventory :jobs]))))))))

(deftest hard-timeout-override-terminates-subprocess-and-retains-run-evidence
  (with-fixture
    (fn [fx]
      (git-project! fx [(assoc (job "a-slow" ["sh" "-c" "sleep 60"])
                              :timeout-ms 120000)
                        (assoc (job "b-dependent" ["true"] ["a-slow"])
                               :timeout-ms 120000)
                        (assoc (job "c-independent" ["true"])
                               :timeout-ms 120000)])
      (let [env (ygg-shim! fx)
            r (exec! (:project fx)
                     [(:bb fx) (:shard fx) "run" "--workers" "1"
                      "--timeout" "2s" "--inventory" (:bb fx) "inventory.clj"]
                     env 45000)
            run (file (:project fx) ".ygg" "runs" "run-fixed-mock-run")
            report-result (report (assoc fx :run run))
            entries (into {} (map (juxt :id identity)) (get-in report-result [:edn :jobs]))
            source (edn/read-string (slurp (file run "source.edn")))
            manifest (edn/read-string (slurp (file run "jobs.edn")))]
        (is (= 1 (:exit r)) (:out r))
        (is (str/includes? (:out r) "SHARD HARD TIMEOUT OVERRIDE 2000 ms for 3 jobs"))
        (is (str/includes? (:out r) "SHARD CLEANED"))
        (is (= :fail (get-in report-result [:edn :overall])))
        (is (= 2000 (:hard-timeout-override-ms source)))
        (is (= {"a-slow" 120000 "b-dependent" 120000 "c-independent" 120000}
               (:declared-timeouts-ms source)))
        (is (= [2000 2000 2000] (mapv :timeout-ms (:jobs manifest))))
        (is (= :timed-out (get-in entries ["a-slow" :status])))
        (is (= 2000 (get-in entries ["a-slow" :start-evidence :timeout-ms])))
        (is (= :blocked (get-in entries ["b-dependent" :status])))
        (is (= :passed (get-in entries ["c-independent" :status])))))))

(deftest public-adaptive-cli-runs-without-history
  (with-fixture
    (fn [fx]
      (git-project! fx [(job "a" ["true"])])
      (let [env (ygg-shim! fx)
            r (exec! (:project fx)
                     [(:bb fx) (:shard fx) "run" "--workers" "1"
                      "--timeout" "10s" "--soft-timeout" "100ms"
                      "--timeout-factor" "2" "--inventory" (:bb fx) "inventory.clj"]
                     env 45000)
            run (file (:project fx) ".ygg" "runs" "run-fixed-mock-run")
            manifest (edn/read-string (slurp (file run "jobs.edn")))
            policy (get-in manifest [:timeout-policy :jobs "a"])]
        (is (= 0 (:exit r)) (:out r))
        (is (str/includes? (:out r) "SHARD SOFT TIMEOUT COVERAGE eligible 0 no-history 1 hard-precedes 0"))
        (is (str/includes? (:out r) "SHARD CLEANED"))
        (is (= :no-history (:soft-state policy)))
        (is (= 10000 (:hard-timeout-ms policy)))
        (is (= 100 (:soft-minimum-ms policy)))
        (is (= 2M (:timeout-factor policy)))
        (is (nil? (:soft-deadline-ms policy)))
        (is (not (exists? (file run "claims" "a" "soft-timeout.edn"))))
        (is (not (exists? (file run "claims" "a" "abort-request.edn"))))))))

(deftest adaptive-history-selects-most-recent-compatible-normal-receipt
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            n (-> (:worker embedded) meta :ns)
            history-reader (ns-resolve n 'recent-run-data)
            baseline (ns-resolve n 'latest-normal-executions)
            schedule-data (ns-resolve n 'scheduling-data)
            prepare (ns-resolve n 'prepare-run-plan!)
            discover (ns-resolve n 'run-inventory!)
            a (job "a" ["true"])
            b (job "b" ["true"])
            c (job "c" ["true"])
            d (job "d" ["true"])
            e (job "e" ["true"])
            jobs [a b c d e]
            root (:project fx)
            seed (fn [ordinal js observations]
                   (seed-schedule-history-run! fx ordinal js observations))
            normal (fn [ms] {:status :passed :duration-ms ms})
            first-run (seed 1 [a b] {"a" (normal 120000) "b" (normal 9000)})
            ;; This run remains incomplete, but its completed failure is
            ;; legitimate measurement evidence. The missing c stays unknown.
            later (seed 2 [a c] {"a" {:status :failed :duration-ms 180000}})
            _ (seed 3 [a d] {"a" {:status :timed-out :duration-ms 1800000}
                              "d" {:status :timed-out :duration-ms 1800000}})
            _ (seed 4 [(assoc a :unit {:type :different})] {"a" (normal 1)})
            invalid (seed 5 [a] {"a" (normal 2)})
            _ (spit (file invalid "schedule.edn") "{}")
            _ (seed 6 [b] {"b" (normal 0)})
            older-completion (seed 7 [a] {"a" (normal 10)})
            receipt (file older-completion "results" "a.edn")
            _ (spit receipt (pr-str (assoc (edn/read-string (slurp receipt))
                                          :completed-at "2026-10-28T00:00:00Z")))
            _ (enumerate! fx jobs)
            manifest (read-manifest fx)
            history (vec (history-reader root))
            actual (baseline history manifest)
            data (schedule-data root jobs)]
        (is (= #{"a" "b"} (set (keys actual))))
        (is (= 180000 (get-in actual ["a" :duration-ms])))
        (is (= :failed (get-in actual ["a" :status])))
        (is (= (.getName later) (get-in actual ["a" :run-id])))
        (is (= "results/a.edn" (get-in actual ["a" :receipt])))
        (is (= "report-test-worker" (get-in actual ["a" :worker-id])))
        (is (= "2026-10-28T00:00:01Z" (get-in actual ["a" :completed-at])))
        (is (= (:inventory-sha256 (edn/read-string (slurp (file later "jobs.edn"))))
               (get-in actual ["a" :inventory-sha256])))
        (is (= 0 (get-in actual ["b" :duration-ms]))
            "A valid millisecond-resolution zero is not missing history")
        (is (= actual (baseline (reverse history) manifest)))
        (is (= {} (baseline [] manifest)))
        (is (= {} (baseline [(assoc (first history) :baseline-source? false)] manifest)))
        (is (= {} (baseline history (assoc manifest :jobs
                                             [(assoc a :runtime :node)]))))
        (is (= {} (baseline history (assoc-in (assoc manifest :jobs [a])
                                                [:runtimes :jvm :execution] :persistent-jvm))))
        (is (= 1800000 (get-in data [:estimated "a"]))
            "Historical timeout still affects scheduling but not the adaptive baseline")
        (is (every? #(pos? (get-in data [:estimated %])) ["c" "d" "e"]))
        (let [plan (with-redefs-fn {discover (fn [& _] {:jobs jobs})}
                     (fn [] (prepare root (apply str (repeat 40 "a"))
                                     {:workers 1 :inventory-command ["fixture"]} false)))]
          (is (= actual (:latest-normal-executions plan))))
        (is (exists? first-run))))))

(deftest immutable-timeout-policy-is-validated-and-bound-to-manifest-identity
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            n (-> (:worker embedded) meta :ns)
            bind (ns-resolve n 'bind-timeout-policy!)
            read-manifest! (ns-resolve n 'read-manifest!)
            resolve-policies (requiring-resolve 'shard.timeout-policy/resolve-policies)
            coverage (requiring-resolve 'shard.timeout-policy/coverage)
            inventory-identity (ns-resolve n 'inventory-identity)
            jobs [(assoc (job "a" ["true"]) :timeout-ms 900000)
                  (assoc (job "b" ["true"]) :timeout-ms 900000)
                  (assoc (job "c" ["true"]) :timeout-ms 900000)]
            opts {:soft-timeout-ms 300000 :timeout-factor 2M}]
        (enumerate! fx jobs)
        (let [run (:run fx)
              path (file run "jobs.edn")
              legacy (read-manifest fx)
              baseline (fn [id ms]
                         {:run-id "run-prior" :inventory-sha256 (:inventory-sha256 legacy)
                          :receipt (str "results/" id ".edn") :job-id id
                          :runtime :jvm :unit {:type :namespace}
                          :execution :subprocess :worker-id "previous-worker"
                          :completed-at "2026-10-28T00:00:01Z"
                          :status :passed :duration-ms ms})
              policies (resolve-policies (:jobs legacy) opts
                                         {"a" (baseline "a" 120000)
                                          "b" (baseline "b" 600000)})
              bound (bind legacy opts policies)
              rehash (fn [m] (assoc m :inventory-sha256
                                     ((:digest embedded)
                                      ((:canonical embedded) (inventory-identity m)))))
              write! (fn [m] (spit path (pr-str m)))]
          (is (= legacy (read-manifest! run)))
          (is (= 2 (:version bound)))
          (is (not= (:inventory-sha256 legacy) (:inventory-sha256 bound)))
          (is (= {:disabled 0 :eligible 1 :no-history 1 :hard-precedes 1}
                 (coverage policies)))
          (write! bound)
          (is (= bound (read-manifest! run)))
          (is (= 300000 (get-in bound [:timeout-policy :jobs "a" :soft-deadline-ms])))
          (is (nil? (get-in bound [:timeout-policy :jobs "b" :soft-deadline-ms])))
          (is (nil? (get-in bound [:timeout-policy :jobs "c" :soft-deadline-ms])))
          ;; A change without a digest update is rejected even if still
          ;; structurally valid; rehashing malformed policies is not enough.
          (write! (assoc-in bound [:timeout-policy :jobs "a" :baseline :worker-id] "other"))
          (is (thrown? Exception (read-manifest! run)))
          (doseq [invalid [(update-in bound [:timeout-policy :jobs] dissoc "c")
                           (assoc-in bound [:timeout-policy :jobs "a" :soft-deadline-ms] 1)
                           (assoc-in bound [:timeout-policy :jobs "a" :hard-timeout-ms] 1)
                           (assoc-in bound [:timeout-policy :jobs "a" :baseline :runtime] :node)
                           (assoc-in bound [:timeout-policy :jobs "a" :baseline :receipt] "../a.edn")
                           (assoc-in bound [:timeout-policy :jobs "a" :baseline :completed-at] "invalid")
                           (assoc-in bound [:timeout-policy :jobs "b" :soft-state] :eligible)
                           (assoc-in bound [:timeout-policy :options :unrecognized] true)]]
            (write! (rehash invalid))
            (is (thrown? Exception (read-manifest! run))))
          (write! (dissoc bound :timeout-policy))
          (is (thrown? Exception (read-manifest! run)))
          (write! (assoc legacy :timeout-policy (:timeout-policy bound)))
          (is (thrown? Exception (read-manifest! run)))
          (write! legacy)
          (is (= legacy (read-manifest! run))))))))

(deftest timeout-policy-refusal-precedes-worker-admission
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            n (-> (:worker embedded) meta :ns)
            bind (ns-resolve n 'bind-timeout-policy!)
            resolve-policies (requiring-resolve 'shard.timeout-policy/resolve-policies)
            probes (atom 0)]
        (enumerate! fx [(job "a" ["true"])])
        (let [legacy (read-manifest fx)
              bound (bind legacy {} (resolve-policies (:jobs legacy) {} {}))]
          (spit (file (:run fx) "jobs.edn")
                (pr-str (assoc-in bound [:timeout-policy :jobs "a" :soft-state] :eligible)))
          (with-redefs-fn {(:preflight embedded) (fn [& _] (swap! probes inc))}
            (fn []
              (is (thrown? Exception
                           ((:worker embedded) (str (:run fx)) (str (:workspace fx))
                            "jvm" 0 nil)))))
          (is (zero? @probes))
          (is (empty? (seq (.listFiles (file (:run fx) "claims"))))))))))

(deftest soft-crossing-observation-is-bound-to-exact-dispatch-and-not-terminal
  (with-fixture
    (fn [fx]
      (let [embedded (persistent-shard-namespace!)
            n (-> (:worker embedded) meta :ns)
            bind (ns-resolve n 'bind-timeout-policy!)
            resolve-policies (requiring-resolve 'shard.timeout-policy/resolve-policies)
            observe (ns-resolve n 'soft-crossing-observer)
            notice! (ns-resolve n 'read-live-soft-notice!)
            start! (ns-resolve n 'publish-job-start!)
            report! (ns-resolve n 'report-data!)
            await! (ns-resolve n 'await-job-process!)
            adaptive-await! (ns-resolve n 'await-adaptive-process!)
            abort-observer (ns-resolve n 'job-abort-observer)
            publish-abort! (ns-resolve n 'publish-bound-abort!)
            record-session! (ns-resolve n 'record-session!)
            publish-result! (ns-resolve n 'publish-result!)
            read-result! (ns-resolve n 'read-result!)
            observation (ns-resolve n 'duration-observation)
            jobs [(assoc (job "a" ["true"]) :timeout-ms 3000)
                  (assoc (job "b" ["true"]) :timeout-ms 3000)]
            opts {:soft-timeout-ms 100 :timeout-factor 2M}
            run (:run fx)]
        (enumerate! fx jobs)
        (let [legacy (read-manifest fx)
              baseline {:run-id "run-prior" :inventory-sha256 (:inventory-sha256 legacy)
                        :receipt "results/a.edn" :job-id "a" :runtime :jvm
                        :unit {:type :namespace} :execution :subprocess
                        :worker-id "prior" :completed-at "2026-10-28T00:00:01Z"
                        :status :passed :duration-ms 20}
              manifest (bind legacy opts (resolve-policies (:jobs legacy) opts {"a" baseline}))
              [a b] (:jobs manifest)
              started (java.time.Instant/now)
              event (file run "claims" "a" "soft-timeout.edn")]
          (spit (file run "jobs.edn") (pr-str manifest))
          (.mkdir (file run "claims" "a"))
          (start! run manifest a "current-worker" started)
          (is (nil? (observe run manifest b "current-worker" started)))
          (let [observer (observe run manifest a "current-worker" started)]
            (observer 99)
            (is (not (exists? event)))
            (is (nil? (notice! run manifest "a")))
            (observer 100)
            (observer 200)
            (let [original (edn/read-string (slurp event))
                  entry (first (:jobs (report! (str run) false)))]
              (is (= 100 (:elapsed-ms original)))
              (is (= (assoc original :baseline-ms 20 :remaining-at-crossing-ms 2900)
                     (notice! run manifest "a")))
              (is (= "current-worker" (:worker-id original)))
              (is (= (str started) (:started-at original)))
              (is (= :claimed-without-result (:status entry)))
              (is (= :unresolved (:execution-outcome entry)))
              (is (= 100 (get-in entry [:soft-timeout-evidence :elapsed-ms])))
              (is (not (exists? (file run "results" "a.edn"))))
              (doseq [invalid [(assoc original :worker-id "wrong")
                               (assoc original :elapsed-ms 99)
                               (assoc original :elapsed-ms 3000)]]
                (spit event (pr-str invalid))
                (is (thrown? Exception (report! (str run) false)))
                (is (thrown? Exception (notice! run manifest "a"))))
              (spit event (pr-str original))
              ;; A terminal artifact suppresses advice, but this scan does
              ;; not validate it or grant any cleanup authority.
              (let [terminal (file run "results" "a.edn")]
                (spit terminal "{}")
                (is (= :terminal (notice! run manifest "a")))
                (.delete terminal))))
          ;; Exercise the coordinator publisher and worker wait on a live
          ;; process. Publish only once the wait clock reaches the crossing.
          (let [notice (notice! run manifest "a")
                ticket {:selection 1
                        :dispatch ((requiring-resolve 'shard.prompt-broker/dispatch-ticket) notice)}
                sent? (atom false)
                process (.start (ProcessBuilder. ^java.util.List ["setsid" "--wait" "--" "sleep" "10"]))]
            (try
              (record-session! run "a" process)
              (is (= :abort-accepted
                     (adaptive-await! process 3000
                                      (fn [ms]
                                        (when (and (>= ms 100) (compare-and-set! sent? false true))
                                          (is (= :published (:status (publish-abort! run manifest ticket))))))
                                      (abort-observer run manifest a "current-worker" started))))
              (is (.isAlive process) "Arbitration itself does not terminate the child")
              (is (= :accepted (:decision (edn/read-string
                                            (slurp (file run "claims" "a" "abort-ack.edn"))))))
              (let [claim (file run "claims" "a")
                    publish! (requiring-resolve 'shard.job-abort/publish-termination!)
                    verified? (requiring-resolve 'shard.job-abort/verified-receipt?)
                    terminate! (requiring-resolve 'shard.runtime.jvm-session/terminate-owned-subprocess!)
                    proof (terminate! process)]
                (is (not (.isAlive process)))
                (is (not (verified? claim (:dispatch ticket) 3000)))
                (let [entry (first (:jobs (report! (str run) false)))]
                  (is (= :unresolved (:execution-outcome entry)))
                  (is (= :accepted-unverified (get-in entry [:abort-evidence :state]))))
                (is (thrown? Exception (publish! claim 3000 (assoc proof :status :unverified))))
                (is (= :subprocess-group (:scope proof)))
                (publish! claim 3000 proof)
                (is (verified? claim (:dispatch ticket) 3000))
                (is (not (verified? claim (:dispatch ticket) 3001)))
                (is (= :terminated-without-receipt
                       (get-in (report! (str run) false) [:jobs 0 :abort-evidence :state])))
                (spit (file run "logs" "a.log") "aborted fixture")
                (publish-result! run manifest
                                 {:id "a" :runtime (:runtime a) :worker-id "current-worker"
                                  :started-at (str started) :completed-at (str (java.time.Instant/now))
                                  :status :aborted :exit-code nil :duration-ms 3000 :log "logs/a.log"})
                (is (= :aborted (:status (read-result! run manifest "a"))))
                (let [report (report! (str run) false)
                      entry (first (:jobs report))]
                  (is (= :incomplete (:overall report)))
                  (is (= :aborted (:execution-outcome entry)))
                  (is (= :aborted (get-in entry [:abort-evidence :state])))
                  (is (nil? (observation entry)))
                  (is (nil? (observation (assoc entry :timeout-evidence
                                                {:timeout-ms 3000 :elapsed-ms 3000})))))
                ;; A mismatched process group cannot support the receipt.
                (let [f (file claim "session.edn") old (slurp f)]
                  (try
                    (spit f (pr-str (update (edn/read-string old) :pid inc)))
                    (is (thrown? Exception (read-result! run manifest "a")))
                    (is (thrown? Exception (report! (str run) false)))
                    (finally (spit f old)))))
              (finally (.destroyForcibly process)
                       (.waitFor process 5 TimeUnit/SECONDS))))
          ;; Exercise the actual subprocess wait seam separately: it observes
          ;; a live child and allows normal completion, or returns timeout.
          (let [observed (atom [])
                process (.start (ProcessBuilder. ^java.util.List ["sleep" "0.5"]))]
            (try
              (is (true? (await! process 3000
                                 (fn [ms] (swap! observed conj ms)))))
              (is (seq @observed))
              (is (zero? (.exitValue process)))
              (finally (when (.isAlive process) (.destroyForcibly process)))))
          (let [process (.start (ProcessBuilder. ^java.util.List ["sleep" "10"]))]
            (try
              (is (false? (await! process 150 (fn [_] nil))))
              (finally (.destroyForcibly process)
                       (.waitFor process 5 TimeUnit/SECONDS)))))))))

(deftest jvm-control-observation-continues-and-preserves-hard-budget
  (let [exchange (requiring-resolve 'shard.runtime.jvm-session/bounded-exchange!)
        write-frame (requiring-resolve 'shard.protocol/write-frame!)
        read-frame (requiring-resolve 'shard.protocol/read-frame!)
        observe-once (requiring-resolve 'shard.timeout-policy/crossing-observer)
        session {:identity {:worker-id "control-test"} :cancelled? (atom false)}
        request {:type :run :seq 1}
        policy {:soft-state :eligible :soft-deadline-ms 1 :hard-timeout-ms 3000}
        events (atom [])
        release (promise)]
    (with-redefs-fn {write-frame (fn [& _] nil)
                     read-frame (fn [& _] @release)}
      (fn []
        (is (= {:type :result}
               (exchange session request 3000
                         (observe-once policy (fn [ms]
                                                (swap! events conj ms)
                                                (deliver release {:type :result}))))))
        (is (= 1 (count @events)))))
    ;; A late reply released from inside a deliberately delayed observer
    ;; cannot be accepted after the original budget expires.
    (let [late (promise)]
      (with-redefs-fn {write-frame (fn [& _] nil)
                       read-frame (fn [& _] @late)}
        (fn []
          (try
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Timed out awaiting JVM control reply"
                                  (exchange session request 500
                                            (observe-once (assoc policy :hard-timeout-ms 500)
                                                          (fn [_]
                                                            (Thread/sleep 550)
                                                            (deliver late {:type :result})
                                                            (Thread/sleep 50))))))
            (finally (deliver late {:type :result}))))))))

(deftest jvm-control-abort-is-distinct-from-hard-timeout
  (let [exchange (requiring-resolve 'shard.runtime.jvm-session/bounded-exchange!)
        write-frame (requiring-resolve 'shard.protocol/write-frame!)
        read-frame (requiring-resolve 'shard.protocol/read-frame!)
        choose (requiring-resolve 'shard.job-abort/choose)
        dispatch {:inventory-sha256 "inventory" :id "a" :runtime :jvm
                  :worker-id "worker" :started-at "2026-01-01T00:00:00Z"
                  :timeout-ms 3000}
        crossing (assoc dispatch :soft-deadline-ms 1 :elapsed-ms 1)
        abort {:format :shard/job-abort-request :version 1 :dispatch dispatch
               :selection 1 :requested-at "2026-01-01T00:00:01Z"}
        session {:identity {:worker-id "worker"} :cancelled? (atom false)}
        request {:type :run :seq 1}
        release (promise)]
    (with-redefs-fn {write-frame (fn [& _] nil)
                     read-frame (fn [& _] @release)}
      (fn []
        (try
          (let [error (try
                        (exchange session request 3000 nil
                                  (fn [sample!] (choose dispatch crossing abort (sample!))))
                        nil
                        (catch clojure.lang.ExceptionInfo ex (ex-data ex)))]
            (is (= :job-aborted (:shard.runtime.jvm-session/reason error)))
            (is (= 1 (:seq error)))
            (is (false? @(:cancelled? session))))
          (finally (deliver release {:type :result})))))))

(deftest subprocess-ownership-and-interruption-boundaries
  (let [embedded (persistent-shard-namespace!)
        n (-> (:worker embedded) meta :ns)
        active-var (ns-resolve n 'active-job-process)
        interrupt-var (ns-resolve n 'worker-interrupted?)
        launch! (ns-resolve n 'launch-owned-job-process!)
        teardown! (ns-resolve n 'teardown-owned-job-process!)
        clear! (ns-resolve n 'clear-owned-job-process!)
        mark! (ns-resolve n 'mark-worker-interrupted!)
        verified-var (requiring-resolve 'shard.runtime.jvm-session/terminate-owned-subprocess!)
        publish! (ns-resolve n 'publish-coordinator-intent!)
        active (atom nil)
        interrupted (atom false)
        p (Object.)
        other (Object.)
        events (atom [])]
    (with-redefs-fn
      {active-var active interrupt-var interrupted
       verified-var (fn [owned] (swap! events conj [:verified owned]))}
      (fn []
        (is (identical? p (launch! (constantly p))))
        (is (identical? p @active))
        (is (thrown? Exception (launch! (constantly other))))
        (is (thrown? Exception (teardown! other #(swap! events conj %))))
        (clear! other (constantly true))
        (is (identical? p @active))
        (clear! p (constantly false))
        (is (identical? p @active))
        (teardown! p #(swap! events conj %))
        (is (= [p] @events))
        (clear! p (constantly true))
        (is (nil? @active))
        (is (identical? other (launch! (constantly other))))
        (mark!)
        (teardown! other #(swap! events conj [:legacy %]))
        (clear! other (constantly true))
        (is (thrown? Exception (launch! #(do (swap! events conj :launched) p))))
        (is (= [p [:verified other]] @events))))
    (let [started (atom [])
          stopped (atom false)
          events (atom [])
          publish-intent! (fn [intent] (swap! events conj intent) {:status :published})]
      (is (= :published (:status (publish! started stopped publish-intent! :first))))
      (locking started (reset! stopped true))
      (is (= :interrupted (:status (publish! started stopped publish-intent! :late))))
      (is (= [:first] @events)))))

(defn- bind-adaptive-fixture! [fx embedded mode]
  ;; Seed a valid, explicitly synthetic prior normal baseline. The
  ;; history-selection algorithm has its own tests; this gate targets the
  ;; real worker, broker, termination and receipt path.
  (let [n (-> (:worker embedded) meta :ns)
        bind! (ns-resolve n 'bind-timeout-policy!)
        resolve-policies (requiring-resolve 'shard.timeout-policy/resolve-policies)
        legacy (read-manifest fx)
        first-job (first (:jobs legacy))
        id (:id first-job)
        opts {:soft-timeout-ms 1000 :timeout-factor 2M}
        baseline {:run-id "run-acceptance-prior"
                  :inventory-sha256 (:inventory-sha256 legacy)
                  :receipt (str "results/" id ".edn")
                  :job-id id :runtime (:runtime first-job)
                  :unit (:unit first-job) :execution mode
                  :worker-id "prior-worker"
                  :completed-at "2026-10-28T00:00:00Z"
                  :status :passed :duration-ms 200}
        manifest (bind! legacy opts
                        (resolve-policies (:jobs legacy) opts {id baseline}))]
    (spit (file (:run fx) "jobs.edn") (pr-str manifest))
    manifest))

(defn- prepare-native-abort-jvm! [fx]
  ;; The real production session launcher needs a clean Git root for
  ;; replacement admission. All fixture writes happen in disposable
  ;; directories, never in an application repository.
  (let [workspace (:workspace fx)
        test-dir (file workspace "test")]
    (spit (file workspace "deps.edn") (pr-str {:paths ["test"]}))
    ;; Clojure CLI caches are private/transient, not a source mutation.
    (spit (file workspace ".gitignore") "/.cpcache/\n/.ygg/\n")
    (persistent-fixture-ns! test-dir "shard.acceptance-hang-test"
                            "(deftest hangs (Thread/sleep 60000) (is true))")
    (persistent-fixture-ns! test-dir "shard.acceptance-blocked-test"
                            "(deftest must-not-run (is false))")
    (persistent-fixture-ns! test-dir "shard.acceptance-independent-test"
                            "(deftest passes (is true))")
    (doseq [argv [["git" "init" "-q"]
                  ["git" "add" "."]
                  ["git" "-c" "user.name=ShardTest" "-c"
                   "user.email=shard@example.invalid" "commit" "-qm" "fixture"]]]
      (let [r (exec! workspace argv {})]
        (when-not (= 0 (:exit r))
          (throw (ex-info "Cannot prepare native abort fixture Git root" r)))))
    (enumerate-persistent!
     fx (persistent-runtime ["clojure" "-M" "-m" "shard.worker.jvm"])
     [(persistent-job "a-hung" "shard.acceptance-hang-test" [] 15000)
      (persistent-job "b-dependent" "shard.acceptance-blocked-test" ["a-hung"] 15000)
      (persistent-job "c-independent" "shard.acceptance-independent-test" [] 15000)])))

(defn- exercise-adaptive-worker! [mode native]
  ;; Native persistent staging must be visible in the sandbox's read-only
  ;; host tree, not hidden by its private /tmp. Use a disposable home
  ;; directory for that gate. Standalone worker cwd is the actual clone
  ;; (required for long Unix control socket paths).
  (let [fx (fixture (when native (System/getProperty "user.home")))
        prior-script (System/getProperty "babashka.file")
        worker (atom nil)
        complete? (atom false)
        log (file (:run fx) "worker-1.log")]
    (try
      (System/setProperty "babashka.file" (:shard fx))
      (when native
        (let [shim (.toPath (file (:bin fx) "bwrap"))]
          (Files/delete shim)
          (Files/createSymbolicLink shim (.toPath (file native)) attrs)))
      (binding [*fixture-bin* (.getAbsolutePath (:bin fx))]
        (if (= :persistent-jvm mode)
          (prepare-native-abort-jvm! fx)
          (enumerate! fx
                      [(assoc (job "a-hung" ["sleep" "60"]) :timeout-ms 15000)
                       (assoc (job "b-dependent" ["false"] ["a-hung"]) :timeout-ms 15000)
                       (assoc (job "c-independent" ["true"]) :timeout-ms 15000)]))
        (let [embedded (persistent-shard-namespace!)
              n (-> (:worker embedded) meta :ns)
              manifest (bind-adaptive-fixture! fx embedded mode)
              run (:run fx)
              execute! (ns-resolve n 'execute-workers!)
              start-worker! (ns-resolve n 'start-worker!)
              real-start @start-worker!
              script-command! (ns-resolve n 'script-command!)
              console-reader (requiring-resolve 'shard.prompt-broker/console-reader)
              emit-event! (ns-resolve n 'emit-prompt-event!)
              verify-groups! (ns-resolve n 'assert-no-running-sessions!)
              complete-report! (ns-resolve n 'complete-run-report!)
              live-group? (ns-resolve n 'live-in-group?)
              observation (ns-resolve n 'duration-observation)
              events (atom [])
              ;; Real worker CLI and start-worker!, with the fixture's PATH.
              ;; The shell only sets PATH then execs the normal command.
              command ["env" (str "PATH=" (:bin fx) java.io.File/pathSeparator
                                  (System/getenv "PATH"))
                       (:bb fx) (:shard fx)]
              ids (mapv :id (:jobs manifest))
              estimated (zipmap ids (repeat 1000))]
          (spit (file run "schedule.edn")
                (pr-str {:format :shard/schedule :version 1
                         :inventory-sha256 (:inventory-sha256 manifest)
                         :worker-count 1 :runtimes [:jvm]
                         :queues [ids] :estimated-ms estimated}))
          (let [outcomes
                (with-redefs-fn
                  {script-command! (constantly command)
                   console-reader (fn [] (constantly "y"))
                   emit-event! #(swap! events conj %)
                   start-worker! (fn [& args]
                                   (let [child (apply real-start args)]
                                     (reset! worker (:process child))
                                     child))}
                  (fn []
                    ;; Exercise the public coordinator's default arity,
                    ;; including its decision to enable intervention.
                    (execute! run [{:mountpoint (str (:workspace fx))}]
                              manifest nil)))
                exit (.exitValue ^Process @worker)
                receipts (into {} (map (juxt :id identity)) (vals (results fx)))
                result (report fx)
                report-data (:edn result)
                entries (into {} (map (juxt :id identity)) (:jobs report-data))
                hung (get receipts "a-hung")
                independent (get receipts "c-independent")
                termination-file (file run "claims" "a-hung" "abort-termination.edn")
                proof (when (exists? termination-file)
                        (:proof (edn/read-string (slurp termination-file))))
                expected-scope (if (= mode :persistent-jvm)
                                 :admitted-process-group :subprocess-group)
                expected-statuses {"a-hung" :aborted "b-dependent" :blocked
                                   "c-independent" :passed}]
            (is (= 0 exit) (slurp log))
            (is (= 1 (count outcomes)))
            (is (exists? (file run "claims" "a-hung" "abort-request.edn")))
            (is (= 1 (count (filter #(= :abort-intent (:kind %)) @events))))
            (is (= 1 (count (filter #(= :prompt (:kind %)) @events))))
            (is (= expected-statuses (into {} (map (fn [[id r]] [id (:status r)])) receipts)))
            (is (= #{"a-hung" "b-dependent" "c-independent"} (claimed-ids fx)))
            (is (= 1 (:exit result)) (:out result))
            (is (= :fail (:overall report-data)))
            (is (= 3 (:completed report-data)))
            (is (= 1 (get-in report-data [:counts :aborted])))
            (is (= :aborted (get-in entries ["a-hung" :abort-evidence :state])))
            (is (= expected-scope (:scope proof)))
            (is (= (:process-group proof)
                   (get-in entries ["a-hung" :abort-evidence :termination-process-group])))
            (is (= ["a-hung"] (get-in receipts ["b-dependent" :blocked-by])))
            (is (nil? (observation (entries "a-hung"))))
            (is (not (exists? (file run "claims" "a-hung" "timeout.edn"))))
            (if (= mode :persistent-jvm)
              (do (is (not= (:worker-id hung) (:worker-id independent)))
                  (is (str/includes? (slurp log) "SHARD JVM REPLACEMENT ADMITTED")))
              (is (= (:worker-id hung) (:worker-id independent))))
            ;; A terminal receipt alone is not evidence that the host group
            ;; has gone away. Verify native process disappearance separately.
            (when (and (= 0 exit) (= expected-scope (:scope proof))
                       (integer? (:process-group proof)) (pos? (:process-group proof)))
              (verify-groups! run manifest)
              (is (= :fail (:overall (complete-report! run manifest)))
                  "Complete aborted runs are eligible for normal cleanup")
              (let [dead? (not (live-group? (:process-group proof)))]
                (is dead? "Aborted host process group must be gone")
                (when (and dead? (= :fail (:overall report-data))
                           (= expected-statuses
                              (into {} (map (fn [[id r]] [id (:status r)])) receipts)))
                  (reset! complete? true)))))))
      (finally
        (when-let [^Process p @worker]
          (when (.isAlive p)
            (.destroy p)
            ;; Do not delete an unresolved fixture or forcibly kill an
            ;; unverified descendant group from this test harness.
            (.waitFor p 35 TimeUnit/SECONDS)))
        (if prior-script
          (System/setProperty "babashka.file" prior-script)
          (System/clearProperty "babashka.file"))
        (if @complete?
          (remove-tree! (:base fx))
          (println "ADAPTIVE ACCEPTANCE FIXTURE RETAINED" (str (:base fx))))))))

(deftest adaptive-real-subprocess-worker-abort-and-continuation
  ;; Same namespace-capable shim as ordinary worker regression tests.
  ;; Real worker process and actual process-group teardown, not native
  ;; Bubblewrap mount or ZFS acceptance.
  (exercise-adaptive-worker! :subprocess nil))

(deftest adaptive-native-worker-abort-and-replacement
  ;; Opt-in expensive gate. No fallback to the shim or injected JVM
  ;; session when explicitly required.
  (let [required? (= "1" (System/getenv "SHARD_TEST_REQUIRE_ADAPTIVE_NATIVE"))
        native (native-bwrap-path)]
    (if-not required?
      (println "SKIP native adaptive acceptance: set SHARD_TEST_REQUIRE_ADAPTIVE_NATIVE=1")
      (if-not native
        (is false "Native adaptive acceptance requires actual Bubblewrap")
        (do
          (exercise-adaptive-worker! :subprocess native)
          (exercise-adaptive-worker! :persistent-jvm native))))))

(deftest reset-during-adaptive-subprocess-intervention
  ;; Real pidfd reset helper, repository-scoped argv and layout.
  ;; Do not invoke ZFS from disposable fixtures or delete a live clone.
  (doseq [phase [:pending :accepted]]
    (testing (name phase)
      (let [original (fixture)
            root (:project original)
            run (file root ".ygg" "runs" "run-adaptive-reset")
            clone (file root ".ygg" "workers" "1")
            fx (assoc original :run run :workspace clone)
            helper (file (.getParentFile (file (:shard fx))) "reset-processes.py")
            prior-script (System/getProperty "babashka.file")
            started (atom nil)
            safe-to-remove? (atom false)]
        (try
          (.mkdirs (.getParentFile run))
          (.mkdirs clone)
          (System/setProperty "babashka.file" (:shard fx))
          (binding [*fixture-bin* (.getAbsolutePath (:bin fx))]
            (enumerate! fx
                        [(assoc (job "a-hung" ["sleep" "90"]) :timeout-ms 60000)
                         ;; Even if the abort completes first, the run
                         ;; cannot complete normally before reset.
                         (assoc (job "b-independent" ["sleep" "90"]) :timeout-ms 60000)])
            (let [embedded (persistent-shard-namespace!)
                  n (-> (:worker embedded) meta :ns)
                  manifest (bind-adaptive-fixture! fx embedded :subprocess)
                  notice! (ns-resolve n 'read-live-soft-notice!)
                  publish! (ns-resolve n 'publish-bound-abort!)
                  complete-report! (ns-resolve n 'complete-run-report!)
                  verify! (ns-resolve n 'assert-no-running-sessions!)
                  ticket! (requiring-resolve 'shard.prompt-broker/dispatch-ticket)
                  claim (file run "claims" "a-hung")
                  event (file claim "soft-timeout.edn")
                  ack (file claim "abort-ack.edn")
                  reset-processes! (fn []
                                     (exec! root ["python3" (str helper) (str root) (:shard fx)]
                                            {} 70000))]
              (reset! started
                      (start-cli! fx clone
                                  [(:bb fx) (:shard fx) "worker" (str run)
                                   (str clone) "jvm" "1000"] {}))
              (when-not (await-file! event 20000)
                (throw (ex-info "Missing adaptive crossing in reset fixture"
                                {:log (slurp (:log @started))})))
              (let [notice (notice! run manifest "a-hung")]
                (is (map? notice))
                (when (= phase :accepted)
                  (is (= :published
                         (:status (publish! run manifest
                                            {:selection 1 :dispatch (ticket! notice)}))))
                  (when-not (await-file! ack 10000)
                    (throw (ex-info "Missing accepted abort acknowledgement"
                                    {:log (slurp (:log @started))})))
                  (is (= :accepted (:decision (edn/read-string (slurp ack)))))))
              (let [outcome (reset-processes!)]
                (is (= 0 (:exit outcome)) (:out outcome))
                (is (.waitFor ^Process (:process @started) 5 TimeUnit/SECONDS))
                (when (and (= 0 (:exit outcome))
                           (not (.isAlive ^Process (:process @started))))
                  (verify! run manifest)
                  (is (exists? clone) "Signal helper never destroys clones")
                  (is (exists? event) "Retain immutable crossing and claim")
                  (is (not (exists? (file run "results" "b-independent.edn"))))
                  (let [r (report fx)
                        entry (first (get-in r [:edn :jobs]))
                        abort-state (get-in entry [:abort-evidence :state])]
                    (is (= 1 (:exit r)) (:out r))
                    (is (= :incomplete (get-in r [:edn :overall])))
                    (is (thrown? Exception (complete-report! run manifest)))
                    (if (= phase :pending)
                      (do
                        (is (nil? abort-state))
                        (is (= :claimed-without-result (:status entry)))
                        (is (not (exists? (file claim "abort-request.edn")))))
                      ;; Interruption can win before the receipt, or abort
                      ;; can finish first. Neither is a timeout sample.
                      (do
                        (is (#{:accepted-unverified :terminated-without-receipt :aborted}
                             abort-state))
                        (is (#{:claimed-without-result :aborted} (:status entry)))
                        (is (not (exists? (file claim "timeout.edn")))))))
                  (reset! safe-to-remove? true)))))
          (finally
            (when-let [^Process p (:process @started)]
              (when (.isAlive p)
                (.destroy p)
                (.waitFor p 35 TimeUnit/SECONDS)))
            (if prior-script
              (System/setProperty "babashka.file" prior-script)
              (System/clearProperty "babashka.file"))
            (if @safe-to-remove?
              (remove-tree! (:base fx))
              (println "ADAPTIVE RESET FIXTURE RETAINED" (str (:base fx))))))))))

(deftest complete-run-cleanup-rechecks-aborted-jvm-group
  (let [embedded (persistent-shard-namespace!)
        n (-> (:worker embedded) meta :ns)
        complete! (ns-resolve n 'complete-run-report!)
        report-var (ns-resolve n 'report-data!)
        print-var (ns-resolve n 'print-report!)
        session-var (ns-resolve n 'assert-no-running-sessions!)
        live-var (ns-resolve n 'live-in-group?)
        manifest {:inventory-sha256 "fixture" :jobs [{:id "a"}]}
        report {:inventory-sha256 "fixture" :overall :fail :total 1 :completed 1
                :jobs [{:id "a" :status :aborted
                        :abort-evidence {:state :aborted
                                         :termination-scope :admitted-process-group
                                         :termination-process-group 123}}]}
        observed (atom [])
        live? (atom true)
        snapshot (atom report)]
    (with-redefs-fn
      {report-var (fn [_] @snapshot)
       print-var (fn [& _] nil)
       session-var (fn [& _] (swap! observed conj :subprocess-check))
       live-var (fn [group] (swap! observed conj group) @live?)}
      (fn []
        (is (thrown-with-msg? Exception #"Aborted process group remains live"
                              (complete! "fixture" manifest)))
        (is (= [:subprocess-check 123] @observed))
        (reset! live? false)
        (is (= report (complete! "fixture" manifest)))
        ;; Absent or invalid group identity never grants cleanup.
        (doseq [group [nil 0 -1 2147483648]]
          (reset! snapshot (assoc-in report [:jobs 0 :abort-evidence
                                            :termination-process-group] group))
          (is (thrown-with-msg? Exception #"Missing verified abort process group"
                                (complete! "fixture" manifest))))
        (is (= 2 (count (filter #{123} @observed))))))))

(defn -main [& _]
  (let [{:keys [fail error]} (run-tests 'shard-test)]
    (when (pos? (+ fail error)) (System/exit 1))))

(when (= *file* (System/getProperty "babashka.file"))
  (apply -main *command-line-args*))
