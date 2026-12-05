(ns shard.group-teardown-test
  "Real Linux process-group regressions, not Bubblewrap qualification."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [shard.runtime.jvm-session :as runtime])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent TimeUnit]))

(defn- private-var [sym]
  (ns-resolve 'shard.runtime.jvm-session sym))

(defn- await-ready! [ready ^Process process]
  (loop [attempt 0]
    (when-not (.isFile ready)
      (when (or (not (.isAlive process)) (= attempt 300))
        (throw (ex-info "Process fixture did not become ready" {})))
      (Thread/sleep 10)
      (recur (inc attempt)))))

(defn- exercise! [program check!]
  (let [root (.toFile (Files/createTempDirectory "shard-group-teardown-"
                                                (make-array FileAttribute 0)))
        ready (io/file root "ready")
        process (.start (ProcessBuilder. ["setsid" "--wait" "--" "python3" "-c"
                                          program (str ready)]))
        members @(private-var 'group-members!)]
    (try
      (await-ready! ready process)
      (check! process members)
      (finally
        (when (.isAlive process) (.destroyForcibly process))
        (.waitFor process 5 TimeUnit/SECONDS)
        ;; Fixture descendants have bounded lifetimes. Never signal a bare
        ;; group after the wrapper's death even in test cleanup.
        (loop [attempt 0]
          (when (and (< attempt 250) (seq (members (.pid process))))
            (Thread/sleep 100)
            (recur (inc attempt))))
        (is (not (.isAlive process)))
        (is (empty? (members (.pid process))))
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(def ^:private ignores-term
  (str "import signal, sys, time, pathlib\n"
       "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
       "pathlib.Path(sys.argv[1]).touch()\n"
       "time.sleep(10)\n"))

(def ^:private surviving-child
  (str "import os, signal, sys, time, pathlib\n"
       "if os.fork() == 0:\n"
       "    signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
       "    pathlib.Path(sys.argv[1]).touch()\n"
       "    time.sleep(4)\n"
       "    os._exit(0)\n"
       "else:\n"
       "    time.sleep(10)\n"))

(defn- capture-refusal [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo ex ex)))

(deftest same-live-leader-authorizes-forced-escalation
  (exercise! ignores-term
    (fn [process members]
      (let [signal (private-var 'signal-group!) real-signal @signal events (atom [])
            proof (with-redefs-fn
                    {signal (fn [kind leader]
                              (swap! events conj [kind (:pgid leader)])
                              (real-signal kind leader))}
                    #(runtime/terminate-owned-subprocess! process))]
        (is (= [["TERM" (.pid process)] ["KILL" (.pid process)]] @events))
        (is (= :verified (:status proof)))
        (is (= :subprocess-group (:scope proof)))
        (is (not (.isAlive process)))
        (is (empty? (members (.pid process))))))))

(deftest wrapper-lost-during-graceful-teardown-refuses-escalation
  (exercise! surviving-child
    (fn [process members]
      (let [signal (private-var 'signal-group!) real-signal @signal events (atom [])
            refusal (with-redefs-fn
                      {signal (fn [kind leader]
                                (swap! events conj [kind (:pgid leader)])
                                (real-signal kind leader))}
                      #(capture-refusal (fn [] (runtime/terminate-owned-subprocess! process))))]
        (is (= [["TERM" (.pid process)]] @events))
        (is (= :termination-unverified (:shard.runtime.jvm-session/reason (ex-data refusal))))
        (is (not (.isAlive process)))
        (is (seq (members (.pid process))))))))

(deftest wrapper-lost-between-group-scan-and-first-signal
  (exercise! ignores-term
    (fn [process members]
      (let [signal (private-var 'signal-group!) scan (private-var 'group-members!)
            events (atom [])
            refusal (with-redefs-fn
                      {scan (fn [pgid]
                              (let [snapshot (members pgid)]
                                (.destroyForcibly process)
                                (.waitFor process 5 TimeUnit/SECONDS)
                                snapshot))
                       signal (fn [& args] (swap! events conj args))}
                      #(capture-refusal (fn [] (runtime/terminate-owned-subprocess! process))))]
        (is (= :termination-unverified (:shard.runtime.jvm-session/reason (ex-data refusal))))
        (is (empty? @events))
        (is (not (.isAlive process)))))))

(deftest changed-start-identity-refuses-first-signal
  (exercise! ignores-term
    (fn [process members]
      (let [signal (private-var 'signal-group!) scan (private-var 'group-members!)
            details (private-var 'proc-details) real-details @details
            scanned? (atom false) events (atom [])
            refusal (with-redefs-fn
                      {scan (fn [pgid] (let [rows (members pgid)] (reset! scanned? true) rows))
                       details (fn [pid]
                                 (let [row (real-details pid)]
                                   (if (and @scanned? row (= pid (.pid process)))
                                     (assoc row :start-ticks "changed") row)))
                       signal (fn [& args] (swap! events conj args))}
                      #(capture-refusal (fn [] (runtime/terminate-owned-subprocess! process))))]
        (is (= :termination-unverified (:shard.runtime.jvm-session/reason (ex-data refusal))))
        (is (empty? @events))
        (is (.isAlive process))))))

(def ^:private resistant-group
  (str "import os, signal, sys, time, pathlib\n"
       "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
       "if os.fork() == 0:\n"
       "    pathlib.Path(sys.argv[1]).touch()\n"
       "    time.sleep(20)\n"
       "    os._exit(0)\n"
       "else:\n"
       "    time.sleep(10)\n"))

(deftest pidfd-delivery-terminates-multiple-observed-members
  (exercise! resistant-group
    (fn [process members]
      (let [pgid (.pid process)]
        (is (= 2 (count (members pgid))))
        (is (= :verified (:status (runtime/terminate-owned-subprocess! process))))
        (is (not (.isAlive process)))
        (is (empty? (members pgid)))))))

(deftest substituted-member-identity-refuses-before-delivery
  (exercise! resistant-group
    (fn [process members]
      (let [pgid (.pid process) scan (private-var 'group-members!)
            leader ((private-var 'verify-group-leader!) process)
            deliver! (private-var 'signal-group!)
            observed (members pgid)
            refusal (with-redefs-fn
                      {scan (fn [_] (mapv #(if (= pgid (:pid %)) %
                                            (assoc % :start-ticks "0")) observed))}
                      #(capture-refusal (fn [] (deliver! "KILL" leader))))]
        (is (= 2 (count observed)))
        (is (= :termination-unverified (:shard.runtime.jvm-session/reason (ex-data refusal))))
        (is (.isAlive process))
        (is (= (set (map :pid observed)) (set (map :pid (members pgid)))))
        ;; Real verified delivery must still work after the refused sample.
        (is (= :verified (:status (runtime/terminate-owned-subprocess! process))))))))
