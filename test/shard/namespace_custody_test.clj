(ns shard.namespace-custody-test
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [shard.runtime.namespace-custody :as custody])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent TimeUnit]))

(defn- wait-file! [f]
  (loop [n 0]
    (cond (.isFile f) (slurp f)
          (= n 500) (throw (ex-info "Fixture marker absent" {:file (str f)}))
          :else (do (Thread/sleep 10) (recur (inc n))))))

(defn- exercise! [mode check!]
  (let [root (.toFile (Files/createTempDirectory "custody-phase-" (make-array FileAttribute 0)))
        dir (custody/create-phase! root 1 0)
        marker (io/file root "payload")
        owner (atom nil)
        bb (.getCanonicalPath (io/file "/proc/self/exe"))
        program (str "(require '[shard.runtime.pid-namespace :as p] '[shard.runtime.jvm-session :as j]) "
                     "(let [token (str (java.util.UUID/randomUUID)) "
                     "child (.start (ProcessBuilder. (into [\"setsid\" \"unshare\" \"-Urpf\"] (p/gate-command token "
                     (pr-str ["sh" "-c" (str "printf ready > " marker "; sleep " (if (= mode :normal) 0 20))]) ")))) "
                     "watcher (j/pin-subprocess-namespace! child token)] "
                     "(p/release! child watcher) "
                     (if (= mode :normal)
                       "(.waitFor child) (p/verify-terminated! watcher))"
                       "(Thread/sleep 20000))"))
        builder (ProcessBuilder. [bb "-cp" (.getCanonicalPath (io/file "src")) "-e" program])]
    (try
      (.put (.environment builder) custody/environment-key dir)
      (.redirectErrorStream builder true)
      (.redirectOutput builder (io/file root "owner.log"))
      (reset! owner (.start builder))
      (is (= "ready" (wait-file! marker)))
      (when (not= mode :normal) (.destroyForcibly ^Process @owner))
      (is (.waitFor ^Process @owner 5 TimeUnit/SECONDS) (slurp (io/file root "owner.log")))
      (is (= (if (= mode :normal) 0 137) (.exitValue ^Process @owner)))
      (check! root {:custody-dir dir :process @owner})
      (finally
        (when-let [^Process p @owner]
          (when (.isAlive p) (.destroyForcibly p))
          (.waitFor p 5 TimeUnit/SECONDS))
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest supervisor-reconciles-original-worker-and-namespace-retirement
  (exercise! :normal
    (fn [_ {:keys [custody-dir] :as worker}]
      (is (= {:status :records-reconciled :count 1} (custody/verify-phase! worker)))
      (let [files (seq (.listFiles (io/file custody-dir)))
            pin (first (filter #(.endsWith (.getName %) "-pin.edn") files))
            retired (first (filter #(.endsWith (.getName %) "-retired.edn") files))
            original (edn/read-string (slurp retired))]
        (is (= 2 (count files)))
        (is (= original (assoc (edn/read-string (slurp pin)) :event :retired)))
        (spit retired (pr-str (assoc original :owner-pid 1)))
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! worker)))
        (spit retired (str (pr-str original) " {}"))
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! worker)))
        (.delete retired)
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! worker)))
        (Files/createSymbolicLink (.toPath retired) (.toPath pin) (make-array FileAttribute 0))
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! worker)))
        (.delete retired)
        (spit retired (pr-str original))
        (spit (io/file custody-dir "unexpected") "")
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! worker)))))))

(deftest abrupt-worker-death-leaves-unresolved-phase-evidence
  (exercise! :abrupt
    (fn [_ {:keys [custody-dir] :as worker}]
      (is (= 1 (count (.listFiles (io/file custody-dir)))))
      (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! worker))))))

(deftest supervisor-does-not-trust-retirement-record-for-live-init
  (let [root (.toFile (Files/createTempDirectory "custody-live-" (make-array FileAttribute 0)))
        dir (custody/create-phase! root 1 0)
        owner (.start (ProcessBuilder. ["true"]))
        child (.start (ProcessBuilder. ["setsid" "sleep" "20"]))
        id (str (java.util.UUID/randomUUID))]
    (try
      (.waitFor owner 5 TimeUnit/SECONDS)
      (let [raw (Files/readString (.toPath (io/file "/proc" (str (.pid child)) "stat")))
            ticks (nth (clojure.string/split (subs raw (+ 2 (.lastIndexOf raw ")"))) #"\s+") 19)
            pin {:format :shard/namespace-custody :version 1 :event :pin :id id
                 :owner-pid (.pid owner) :watcher-pid 1 :init-pid (.pid child)
                 :init-start-ticks ticks :namespace "pid:[123]"}
            worker {:custody-dir dir :process owner}]
        (is (= {:status :records-reconciled :count 0} (custody/verify-phase! worker)))
        (spit (io/file dir (str id "-pin.edn")) (pr-str pin))
        (spit (io/file dir (str id "-retired.edn")) (pr-str (assoc pin :event :retired)))
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! worker)))
        (.destroyForcibly child)
        (is (.waitFor child 5 TimeUnit/SECONDS))
        (is (= {:status :records-reconciled :count 1} (custody/verify-phase! worker))))
      (finally
        (when (.isAlive child) (.destroyForcibly child))
        (.waitFor child 5 TimeUnit/SECONDS)
        (doseq [f (reverse (file-seq root))] (.delete f))))))
