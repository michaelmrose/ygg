(ns shard.failed-selection-test
  (:require [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]])
  (:import [java.nio.file Files Paths]
           [java.nio.file.attribute FileAttribute]))

(def ^:private attrs (make-array FileAttribute 0))
(def ^:private api
  (delay
    ;; Load the actual coordinator, excluding only the CLI invocation.
    (let [script (.getCanonicalFile (io/file "shard"))
          source (str/trimr (slurp script))
          ending "(apply -main *command-line-args*)"
          n (create-ns (gensym "shard_failed_selection_"))
          old (System/getProperty "babashka.file")]
      (assert (str/ends-with? source ending))
      (try
        (System/setProperty "babashka.file" (str script))
        (binding [*ns* n]
          (load-string (subs source 0 (- (count source) (count ending)))))
        (finally
          (if old (System/setProperty "babashka.file" old)
              (System/clearProperty "babashka.file"))))
      n)))

(defn- gate [name & args] (apply (ns-resolve @api name) args))

(defn- job [id deps]
  {:id id :gate :test :runtime :jvm :unit {:type :namespace :name id}
   :command ["bb" "script/gesso_test.clj" "gate:prepared" id]
   :depends-on deps :timeout-ms 5000 :requires #{}})

(defn- inventory [jobs]
  {:runtimes {:jvm {:identity "fixture" :capabilities #{}}} :jobs jobs})

(defn- fixture! [jobs outcomes f]
  (let [root (.getCanonicalFile (.toFile (Files/createTempDirectory "shard-failed-" attrs)))
        runs (io/file root ".ygg" "runs")
        run (io/file runs "run-fixture")
        latest (io/file runs "latest")]
    (try
      (.mkdirs runs)
      (let [manifest (gate 'inventory-manifest! root "fixture-head"
                           {:snapshot-guid "fixture"} (inventory jobs))]
        (gate 'publish! run manifest)
        (spit (io/file run "schedule.edn")
              (pr-str {:format :shard/schedule :version 1
                       :inventory-sha256 (:inventory-sha256 manifest)
                       :worker-count 2 :runtimes [:jvm :jvm]
                       :queues [(mapv :id jobs) []]}))
        (Files/createSymbolicLink (.toPath latest) (Paths/get "run-fixture" (make-array String 0)) attrs)
        (doseq [[id status extra] outcomes]
          (.mkdir (io/file run "claims" id))
          (spit (io/file run "logs" (str id ".log")) "fixture\n")
          (gate 'publish-result! run manifest
                (merge {:id id :runtime :jvm :worker-id "fixture-worker"
                        :started-at "2026-12-01T00:00:00Z" :completed-at "2026-12-01T00:00:01Z"
                        :duration-ms 1000 :log (str "logs/" id ".log") :status status
                        :exit-code (case status :passed 0 :failed 1 nil)} extra)))
        (f root run latest))
      (finally
        (with-open [stream (Files/walk (.toPath root) (make-array java.nio.file.FileVisitOption 0))]
          (doseq [p (reverse (sort-by #(.getNameCount %) (iterator-seq (.iterator stream))))]
            (Files/deleteIfExists p)))))))

(deftest retry-uses-validated-receipts-and-current-dependencies
  (let [jobs [(job "browser" ["prepare"]) (job "prepare" []) (job "unrelated" [])
              (job "timeout" []) (job "blocked" ["browser"]) (job "error" [])]
        outcomes [["prepare" :passed] ["unrelated" :passed] ["browser" :failed]
                  ["timeout" :timed-out] ["blocked" :blocked {:blocked-by ["browser"]}]
                  ["error" :execution-error {:error "fixture"}]]]
    (fixture! jobs outcomes
      (fn [root run latest]
        (let [before (slurp (io/file run "jobs.edn"))
              retry (gate 'latest-failed-selection! root)
              updated (mapv #(if (= "browser" (:id %)) (assoc % :timeout-ms 7000) %) jobs)
              selected (gate 'failed-inventory! (:ids retry) (inventory updated))
              calls (atom [])]
          (is (= {:run "run-fixture" :workers 2 :ids ["blocked" "browser" "error" "timeout"]} retry))
          (is (= ["browser" "prepare" "timeout" "blocked" "error"] (mapv :id (:jobs selected))))
          (is (= 7000 (:timeout-ms (first (:jobs selected)))))
          (is (= before (slurp (io/file run "jobs.edn"))))
          (is (= "run-fixture" (str (Files/readSymbolicLink (.toPath latest)))))
          (is (thrown-with-msg? Exception #"absent" (gate 'failed-inventory! ["removed"] (inventory updated))))
          (is (thrown-with-msg? Exception #"Duplicate" (gate 'failed-inventory! ["browser"] (inventory (conj updated (first updated))))))
          (is (thrown-with-msg? Exception #"absent" (gate 'failed-inventory! ["browser"] (inventory (filterv #(not= "prepare" (:id %)) updated)))))
          (with-redefs-fn {(ns-resolve @api 'run-inventory!) (fn [_ argv] (swap! calls conj argv) (inventory updated))
                           (ns-resolve @api 'preflight-once!) (fn [_ head] (swap! calls conj head) {:status :passed})}
            (fn []
              (let [plan (gate 'parallel-preparation! root "current-head" {:workers 2 :retry retry :hard-timeout-ms 900000})]
                (is (= 5 (:job-count plan)))
                (is (= #{"browser" "prepare" "timeout" "blocked" "error"}
                       (set (map :id (get-in plan [:inventory :jobs])))))
                (is (every? #(= 900000 (:timeout-ms %)) (get-in plan [:inventory :jobs])))
                (is (= {:status :passed} (:preflight plan)))
                (is (= #{"current-head" ["bb" "script/gesso_test.clj" "inventory:prepared" "all"]} (set @calls)))))))))))

(deftest retry-refuses-unsafe-history
  (fixture! [(job "a" [])] []
    (fn [root _ latest]
      (is (= ["a"] (:ids (gate 'latest-failed-selection! root))))
      (Files/delete (.toPath latest))
      (is (thrown-with-msg? Exception #"No published" (gate 'latest-failed-selection! root)))
      (Files/createSymbolicLink (.toPath latest) (Paths/get "../run-fixture" (make-array String 0)) attrs)
      (is (thrown-with-msg? Exception #"Unsafe" (gate 'latest-failed-selection! root)))))
  (fixture! [(assoc-in (job "a" []) [:unit :type] :gesso-assurance-job)] [["a" :passed]]
    (fn [root _ _]
      (is (thrown-with-msg? Exception #"Managed assurance" (gate 'latest-failed-selection! root))))))

(deftest interrupted-retries-retain-every-unverified-job
  (let [jobs [(job "passed" []) (job "failed" []) (job "claimed" [])
              (job "ready" []) (job "waiting" ["failed"])]
        outcomes [["passed" :passed] ["failed" :failed]]]
    (fixture! jobs outcomes
      (fn [root run _]
        (.mkdir (io/file run "claims" "claimed"))
        (spit (io/file run "logs" "claimed.log") "interrupted\n")
        ;; A temporary result is not a published passing receipt.
        (spit (io/file run "results" ".ready.12345678-1234-1234-1234-123456789abc.tmp")
              "{:status :passed}")
        (let [report (gate 'report-data! (str run) false)
              retry (gate 'latest-failed-selection! root)
              selected (gate 'failed-inventory! (:ids retry) (inventory jobs))]
          (is (= :incomplete (:overall report)))
          (is (= 2 (:completed report)))
          (is (= {"passed" :passed "failed" :failed "claimed" :claimed-without-result
                  "ready" :ready "waiting" :waiting}
                 (into {} (map (juxt :id :status)) (:jobs report))))
          (is (= ["claimed" "failed" "ready" "waiting"] (:ids retry)))
          (is (= 2 (:workers retry)))
          (is (= #{"claimed" "failed" "ready" "waiting"}
                 (set (map :id (:jobs selected)))))
          ;; A second interrupted retry must preserve the outstanding set,
          ;; not merely the jobs that reached a terminal failure this time.
          (fixture! (:jobs selected) [["failed" :passed] ["ready" :failed]]
            (fn [next-root _ _]
              (is (= ["claimed" "ready" "waiting"]
                     (:ids (gate 'latest-failed-selection! next-root))))))
          ;; Do not silently classify a corrupt receipt as a valid pass.
          (let [receipt (io/file run "results" "passed.edn")]
            (spit receipt (pr-str (assoc (clojure.edn/read-string (slurp receipt)) :exit-code 1)))
            (is (thrown-with-msg? Exception #"Passed result has nonzero"
                                  (gate 'latest-failed-selection! root)))))))))

(deftest all-passed-is-a-noop-and-options-are-limited
  (fixture! [(job "a" [])] [["a" :passed]]
    (fn [root _ latest]
      (is (= [] (:ids (gate 'latest-failed-selection! root))))
      (let [old (System/getProperty "user.dir")]
        (try
          (System/setProperty "user.dir" (str root))
          (is (str/includes? (with-out-str (gate 'run! (gate 'failed-options! []))) "no unsuccessful jobs"))
          (is (= "run-fixture" (str (Files/readSymbolicLink (.toPath latest)))))
          (finally (System/setProperty "user.dir" old))))))
  (is (= {:failed? true :scope nil} (gate 'failed-options! [])))
  (let [opts (gate 'failed-options! ["--workers" "6" "--timeout" "20m" "--soft-timeout" "5m" "--timeout-factor" "2"])]
    (is (= 6 (:workers opts)))
    (is (= 1200000 (:hard-timeout-ms opts)))
    (is (= 300000 (:soft-timeout-ms opts))))
  (doseq [args [["--scope" "all"] ["--namespace" "a.b"] ["--path" "test"]
                ["--inventory" "true"] ["--assurance-run" "run.edn"] ["--workers" "0"]]]
    (is (thrown? Exception (gate 'failed-options! args)))))

(deftest ygg-failed-forwards-options-and-exit-status
  (let [dir (.toFile (Files/createTempDirectory "ygg-failed-cli-" attrs))
        ygg (io/file dir "ygg") shard (io/file dir "shard")
        invoke (fn [& args] (apply shell/sh (concat ["bb" (str ygg)] args [:dir (str dir)])))]
    (try
      (spit ygg (slurp "ygg"))
      (spit shard "#!/bin/sh\nprintf '%s\\n' \"$@\"\nexit 7\n")
      (is (.setExecutable shard true))
      (let [r (invoke "failed")]
        (is (= 7 (:exit r)))
        (is (= ["failed"] (str/split-lines (:out r)))))
      (let [r (invoke "failed" "-n" "6" "--timeout" "20m" "--soft-timeout" "5m" "--timeout-factor" "2")]
        (is (= 7 (:exit r)))
        (is (= ["failed" "--workers" "6" "--timeout" "20m" "--soft-timeout" "5m" "--timeout-factor" "2"]
               (str/split-lines (:out r)))))
      (spit (io/file dir "ygg.edn") "{:n 3}")
      (is (= ["failed" "--workers" "3"] (str/split-lines (:out (invoke "failed")))))
      (is (not= 7 (:exit (invoke "failed" "--run" "run-other"))))
      (finally
        (doseq [f [ygg shard (io/file dir "ygg.edn") dir]] (.delete f))))))
