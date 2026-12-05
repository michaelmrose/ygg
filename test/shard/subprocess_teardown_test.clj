(ns shard.subprocess-teardown-test
  "Exercise the actual subprocess dispatch with real setsid groups. The
   sandbox command is replaced only in this test; no native isolation credit."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent TimeUnit]))

(defn- dispatch-vars []
  (let [source (str/trimr (slurp "shard"))
        terminal "(apply -main *command-line-args*)"
        n (create-ns (gensym "subprocess_teardown_loaded_"))]
    (when-not (str/ends-with? source terminal)
      (throw (ex-info "Shard entrypoint changed" {})))
    (binding [*ns* n]
      (load-string (subs source 0 (- (count source) (count terminal)))))
    (into {} (for [sym '[execute! sandbox-command active-job-process
                         launch-owned-job-process! clear-owned-job-process! live-in-group?]]
               [sym (or (ns-resolve n sym)
                        (throw (ex-info "Missing dispatch function" {:symbol sym})))]))))

(def ^:private dispatch (delay (dispatch-vars)))

(defn- exercise! [command timeout-ms setup! check!]
  (let [{:syms [execute! sandbox-command active-job-process launch-owned-job-process!
                clear-owned-job-process! live-in-group?]} @dispatch
        root (.toFile (Files/createTempDirectory "shard-subprocess-"
                                                 (make-array FileAttribute 0)))
        run (io/file root "run") work (io/file root "work")
        claim (io/file run "claims" "job")
        active (atom nil) child (atom nil) launch @launch-owned-job-process!]
    (try
      (.mkdirs claim) (.mkdir work)
      (setup! claim)
      (with-redefs-fn
        {sandbox-command (fn [_ argv _] argv)
         active-job-process active
         launch-owned-job-process! (fn [start!] (let [p (launch start!)] (reset! child p) p))}
        (fn []
          (let [outcome (try
                          (execute! run {:id "job" :gate :test :command command :timeout-ms timeout-ms}
                                    work (io/file root "job.log")
                                    {"HOME" (str work) "TMPDIR" (str work)} nil nil)
                          (catch clojure.lang.ExceptionInfo ex ex))]
            (check! outcome @child active live-in-group? claim))))
      (finally
        (when-let [^Process p @child]
          ;; Test commands are bounded; clean up the actual directly owned
          ;; child, then wait for any fixture descendants to exit naturally.
          (when (.isAlive p) (.destroyForcibly p))
          (.waitFor p 5 TimeUnit/SECONDS)
          (loop [attempt 0]
            (when (and (< attempt 80) (live-in-group? (.pid p)))
              (Thread/sleep 100)
              (recur (inc attempt))))
          (is (not (.isAlive p)))
          (is (not (live-in-group? (.pid p)))))
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest ordinary-dispatch-completion-and-timeout
  (doseq [[command deadline status exit]
          [[ ["true"] 3000 :passed 0]
           [ ["sh" "-c" "exit 7"] 3000 :failed 7]
           [ ["sleep" "5"] 300 :timed-out nil]]]
    (exercise! command deadline (constantly nil)
      (fn [result p active live? claim]
        (is (= status (:status result)))
        (is (= exit (:exit-code result)))
        (is (nil? @active))
        (is (not (.isAlive ^Process p)))
        (is (not (live? (.pid ^Process p))))
        (is (= (.pid ^Process p)
               (:pid (edn/read-string (slurp (io/file claim "session.edn"))))))))))

(deftest post-launch-publication-failure-is-not-terminal-receipt
  (exercise! ["sleep" "5"] 3000 #(spit (io/file % "session.edn") ":existing")
    (fn [result p active live? claim]
      (is (instance? clojure.lang.ExceptionInfo result))
      (is (str/includes? (.getMessage ^Exception result) "claim retained"))
      (is (nil? @active))
      (is (not (.isAlive ^Process p)))
      (is (not (live? (.pid ^Process p))))
      (is (= ":existing" (slurp (io/file claim "session.edn")))))))

(deftest exited-wrapper-with-live-group-cannot-publish-success
  (exercise! ["sh" "-c" "sleep 4 & exit 0"] 3000 (constantly nil)
    (fn [result p active live? claim]
      (is (instance? clojure.lang.ExceptionInfo result))
      (is (= :termination-unverified (:shard.runtime.jvm-session/reason (ex-data result))))
      (is (not (.isAlive ^Process p)))
      (is (live? (.pid ^Process p)) "Must not signal a numeric group after losing its wrapper")
      (is (identical? p @active))
      (is (.isFile (io/file claim "session.edn"))))))
