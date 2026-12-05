(ns shard.persistent-namespace-dispatch-test
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [shard.runtime.jvm-session :as jvm]
            [shard.runtime.namespace-custody :as custody]
            [shard.runtime.pid-namespace :as pid])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent TimeUnit]))

(def ^:private digest-value (apply str (repeat 64 "a")))
(def ^:private jobs [{:id "job-a" :runtime :test :unit {:name "fixture.alpha"} :timeout-ms 5000}
                     {:id "job-b" :runtime :test :unit {:name "fixture.beta"} :timeout-ms 5000}])

(defn exercise-owner!
  "Child host fixture. Actual gated namespace and run!; exchange/reply
   validation are fixtures, not an admitted JVM protocol experiment."
  [root]
  (let [root (io/file root)
        identity {:session-id (apply str (repeat 32 "b")) :worker-id "owner"
                  :runtime-fingerprint digest-value}
        context {:kind :persistent-jvm :run-directory (.getCanonicalPath root)
                 :runtime :test :inventory-sha256 digest-value :worker-id "owner"
                 :session identity}
        child (.start (ProcessBuilder. (into ["setsid" "unshare" "-Urpf"]
                                             (pid/gate-command "fixture" ["sleep" "20"]))))
        watcher (atom nil)
        calls (atom [])
        control (Files/createDirectory (.toPath (io/file root "control")) (make-array FileAttribute 0))
        channel (java.nio.channels.SocketChannel/open)
        listener (java.nio.channels.ServerSocketChannel/open)]
    (try
      (reset! watcher (jvm/pin-subprocess-namespace! child "fixture"))
      (binding [custody/*execution* context] (pid/release! child @watcher))
      (let [session {:admitted? true :process child :process-group (.pid child)
                     :identity identity :phase (atom :active) :cancelled? (atom false)
                     :next-seq (atom 1) :completed-job-ids (atom #{})
                     :termination (atom {:status :pending}) :process-termination (atom nil)
                     :pid-namespace-watch @watcher :socket-dir control
                     :channel channel :listener listener}
            exchange (ns-resolve 'shard.runtime.jvm-session 'bounded-exchange!)
            complete (ns-resolve 'shard.runtime.jvm-session 'complete-result!)]
        (with-redefs-fn
          {exchange (fn [_ request & _]
                      (let [f (io/file (str (custody/phase-directory) "-dispatches")
                                       (str (:job-id request) "-dispatch.edn"))]
                        (assert (= request (:request (edn/read-string (slurp f)))))
                        (swap! calls conj (:seq request))
                        {:type :result :status :passed}))
           complete (fn [_ _ reply] reply)}
          (fn []
            (doseq [job jobs]
              (let [claim (io/file root "claims" (:id job))
                    start (:dispatch (custody/subprocess-execution root {:inventory-sha256 digest-value}
                                                                 job "owner" (java.time.Instant/now)))]
                (.mkdirs claim)
                (spit (io/file claim "start.edn") (pr-str start))
                (assert (= :passed (:status (jvm/run! session (:id job) (get-in job [:unit :name]) 5000))))))
            (assert (= [1 2] @calls))
            (let [refused? (try (jvm/run! session "missing" "fixture.missing" 5000) false
                                (catch clojure.lang.ExceptionInfo _ true))]
              (assert refused?)
              (assert (= [1 2] @calls))
              (assert (= :poisoned @(:phase session)))
              (assert (= :verified (:status (jvm/termination-evidence session)))))))
        (spit (io/file root "owner-result.edn") (pr-str {:calls @calls :retired? (not (.isAlive child))})))
      (finally
        (when @watcher (pid/cancel! @watcher))
        (.close channel) (.close listener)
        (when (.isAlive child) (.destroyForcibly child))
        (.waitFor child 5 TimeUnit/SECONDS)))))

(deftest shared-namespace-dispatches-bind-exact-requests-and-original-starts
  (let [root (.toFile (Files/createTempDirectory "persistent-dispatch-" (make-array FileAttribute 0)))
        dir (custody/create-phase! root 1 0)
        bb (.getCanonicalPath (io/file "/proc/self/exe"))
        builder (ProcessBuilder. [bb "-cp" (str (.getCanonicalPath (io/file "src")) ":"
                                                 (.getCanonicalPath (io/file "test")))
                                  "-e" (str "(require 'shard.persistent-namespace-dispatch-test) "
                                            "(shard.persistent-namespace-dispatch-test/exercise-owner! "
                                            (pr-str (str root)) ")")])
        owner (atom nil)]
    (try
      (.put (.environment builder) custody/environment-key dir)
      (.redirectErrorStream builder true)
      (.redirectOutput builder (io/file root "owner.log"))
      (reset! owner (.start builder))
      (is (.waitFor ^Process @owner 15 TimeUnit/SECONDS))
      (is (= 0 (.exitValue ^Process @owner)) (slurp (io/file root "owner.log")))
      (is (= {:calls [1 2] :retired? true} (edn/read-string (slurp (io/file root "owner-result.edn")))))
      (let [worker {:custody-dir dir :process @owner :index 1 :phase 0 :runtime :test
                    :inventory-sha256 digest-value :execution-kind :persistent-jvm :jobs jobs}
            dispatch-dir (io/file (str dir "-dispatches"))
            a (io/file dispatch-dir "job-a-dispatch.edn") b (io/file dispatch-dir "job-b-dispatch.edn")
            first-row (edn/read-string (slurp a)) second-row (edn/read-string (slurp b))
            check! #(custody/verify-phase! worker)]
        (is (= 2 (count (.listFiles dispatch-dir))))
        (is (= (:binding first-row) (:binding second-row)))
        (is (= [1 2] (mapv #(get-in % [:request :seq]) [first-row second-row])))
        (is (= {:status :records-reconciled :count 1} (check!)))
        (doseq [bad [(assoc-in second-row [:request :seq] 1)
                     (assoc-in second-row [:request :seq] 3)
                     (assoc-in second-row [:request :namespace] "fixture.alpha")
                     (assoc-in second-row [:request :session-id] (apply str (repeat 32 "c")))
                     (assoc-in second-row [:request :timeout-ms] 5001)
                     (assoc-in second-row [:binding :wrapper-pid] 1)
                     (assoc-in second-row [:binding :boot-id] "other")
                     (assoc-in second-row [:dispatch :worker-id] "other")
                     (assoc second-row :recorded-at "2000-01-01T00:00:00Z")]]
          (spit b (pr-str bad))
          (is (thrown? clojure.lang.ExceptionInfo (check!))))
        (spit b (pr-str second-row))
        (.delete b)
        (is (thrown? clojure.lang.ExceptionInfo (check!)))
        (Files/createSymbolicLink (.toPath b) (.toPath a) (make-array FileAttribute 0))
        (is (thrown? clojure.lang.ExceptionInfo (check!)))
        (.delete b) (spit b (pr-str second-row))
        (let [start (io/file root "claims" "job-b" "start.edn") original (slurp start)]
          (spit start (pr-str (assoc (:dispatch second-row) :started-at "2000-01-01T00:00:00Z")))
          (is (thrown? clojure.lang.ExceptionInfo (check!)))
          (spit start original))
        (spit (io/file dispatch-dir "unexpected") "{}")
        (is (thrown? clojure.lang.ExceptionInfo (check!)))
        (.delete (io/file dispatch-dir "unexpected"))
        (is (= {:status :records-reconciled :count 1} (check!))))
      (finally
        (when-let [^Process p @owner]
          (when (.isAlive p) (.destroyForcibly p))
          (.waitFor p 5 TimeUnit/SECONDS))
        (doseq [f (reverse (file-seq root))] (.delete f))))))
