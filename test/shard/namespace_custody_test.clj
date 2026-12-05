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

(def ^:private inventory (apply str (repeat 64 "a")))

(defn- execution [root kind]
  (case kind
    :subprocess (custody/subprocess-execution root {:inventory-sha256 inventory}
                                             {:id "job" :runtime :test :timeout-ms 30000}
                                             "worker" "2026-12-05T00:00:00Z")
    :persistent-jvm {:kind kind :run-directory (.getCanonicalPath root)
                     :runtime :test :inventory-sha256 inventory :worker-id "worker"
                     :session {:session-id "session" :worker-id "worker"
                               :runtime-fingerprint inventory}}))

(defn- worker [directory owner kind]
  {:custody-dir directory :process owner :index 1 :phase 0 :runtime :test :inventory-sha256 inventory :execution-kind kind :jobs []})

(defn- exercise! [mode check!]
  (let [root (.toFile (Files/createTempDirectory "custody-phase-" (make-array FileAttribute 0)))
        dir (custody/create-phase! root 1 0)
        marker (io/file root "payload")
        kind (if (= mode :persistent) :persistent-jvm :subprocess)
        context (execution root kind)
        claim (io/file root "claims" "job")
        owner (atom nil)
        bb (.getCanonicalPath (io/file "/proc/self/exe"))
        program (str "(require '[shard.runtime.pid-namespace :as p] '[shard.runtime.jvm-session :as j] '[shard.runtime.namespace-custody :as c]) "
                     "(let [token (str (java.util.UUID/randomUUID)) "
                     "child (.start (ProcessBuilder. (into [\"setsid\" \"unshare\" \"-Urpf\"] (p/gate-command token "
                     (pr-str ["sh" "-c" (str "printf ready > " marker "; sleep " (if (#{:normal :persistent} mode) 0 20))]) ")))) "
                     "watcher (j/pin-subprocess-namespace! child token)] "
                     (when (= kind :subprocess)
                       (str "(spit " (pr-str (str (io/file claim "session.edn")))
                            " (pr-str {:format :shard/job-session :version 1 :pid (.pid child)})) "))
                     "(binding [c/*execution* " (pr-str (when-not (= mode :missing-binding) context)) "] "
                     (if (= mode :missing-binding)
                       "(try (p/release! child watcher) (throw (Exception. \"unexpected release\")) (catch clojure.lang.ExceptionInfo _ (p/force-terminate! watcher)))) "
                       "(p/release! child watcher)) ")
                     (if (#{:normal :persistent :missing-binding} mode)
                       "(.waitFor child) (p/verify-terminated! watcher))"
                       "(Thread/sleep 20000))"))
        builder (ProcessBuilder. [bb "-cp" (.getCanonicalPath (io/file "src")) "-e" program])]
    (try
      (.mkdirs claim)
      (when (= kind :subprocess) (spit (io/file claim "start.edn") (pr-str (:dispatch context))))
      (.put (.environment builder) custody/environment-key dir)
      (.redirectErrorStream builder true)
      (.redirectOutput builder (io/file root "owner.log"))
      (reset! owner (.start builder))
      (when-not (= mode :missing-binding) (is (= "ready" (wait-file! marker))))
      (when (= mode :abrupt) (.destroyForcibly ^Process @owner))
      (is (.waitFor ^Process @owner 5 TimeUnit/SECONDS) (slurp (io/file root "owner.log")))
      (is (= (if (= mode :abrupt) 137 0) (.exitValue ^Process @owner)))
      (check! root (worker dir @owner kind))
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
            worker (worker dir owner :persistent-jvm)
            binding-file (io/file (str dir "-bindings") (str id "-binding.edn"))
            binding (merge ((ns-resolve 'shard.runtime.namespace-custody 'phase-identity!) dir)
                           {:format :shard/namespace-execution-binding :version 1 :pin pin
                            :wrapper-pid (.pid child)
                            :boot-id ((ns-resolve 'shard.runtime.namespace-custody 'boot-id!))
                            :bound-at "2026-12-05T00:00:00Z"
                            :execution (execution root :persistent-jvm)})]
        (is (= {:status :records-reconciled :count 0} (custody/verify-phase! worker)))
        (spit (io/file dir (str id "-pin.edn")) (pr-str pin))
        (spit (io/file dir (str id "-retired.edn")) (pr-str (assoc pin :event :retired)))
        (spit binding-file (pr-str binding))
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! worker)))
        (.destroyForcibly child)
        (is (.waitFor child 5 TimeUnit/SECONDS))
        (is (= {:status :records-reconciled :count 1} (custody/verify-phase! worker))))
      (finally
        (when (.isAlive child) (.destroyForcibly child))
        (.waitFor child 5 TimeUnit/SECONDS)
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest dispatch-binding-matches-original-records-and-run
  (exercise! :normal
    (fn [root {:keys [custody-dir] :as worker}]
      (let [f (first (.listFiles (io/file (str custody-dir "-bindings"))))
            binding (edn/read-string (slurp f))
            claim (io/file root "claims" "job")
            start (io/file claim "start.edn") session (io/file claim "session.edn")
            original-start (slurp start) original-session (slurp session)]
        (is (= :subprocess (get-in binding [:execution :kind])))
        (is (= (edn/read-string original-start) (get-in binding [:execution :dispatch])))
        (is (= (:pid (edn/read-string original-session)) (:wrapper-pid binding)))
        (is (= (:run-directory binding) (.getCanonicalPath root)))
        (is (= :records-reconciled (:status (custody/verify-phase! worker))))
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! (assoc worker :execution-kind :persistent-jvm))))
        (doseq [bad [(assoc binding :boot-id "wrong")
                     (assoc binding :phase 2)
                     (assoc binding :wrapper-pid 1)
                     (assoc-in binding [:execution :runtime] :other)
                     (assoc-in binding [:execution :dispatch :id] "wrong")
                     (assoc-in binding [:execution :inventory-sha256] (apply str (repeat 64 "b")))
                     (assoc-in binding [:pin :owner-pid] 1)]]
          (spit f (pr-str bad))
          (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! worker))))
        (spit f (pr-str binding))
        (spit start (pr-str (assoc (edn/read-string original-start) :started-at "changed")))
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! worker)))
        (spit start original-start)
        (spit session (pr-str {:format :shard/job-session :version 1 :pid 1}))
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! worker)))
        (spit session original-session)
        (.delete f)
        (is (thrown? clojure.lang.ExceptionInfo (custody/verify-phase! worker)))
        (spit f (pr-str binding))
        (is (= :records-reconciled (:status (custody/verify-phase! worker))))))))

(deftest persistent-session-binding-and-missing-binding-refusal
  (exercise! :persistent
    (fn [root {:keys [custody-dir] :as worker}]
      (let [binding (edn/read-string (slurp (first (.listFiles (io/file (str custody-dir "-bindings"))))))]
        (is (= (execution root :persistent-jvm) (:execution binding)))
        (is (= :records-reconciled (:status (custody/verify-phase! worker)))))))
  (exercise! :missing-binding
    (fn [root {:keys [custody-dir]}]
      (is (not (.exists (io/file root "payload"))))
      (is (empty? (seq (.listFiles (io/file custody-dir)))))
      (is (empty? (seq (.listFiles (io/file (str custody-dir "-bindings")))))))))
