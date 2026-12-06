(ns shard.assurance-retention-test
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]))

(defn- runner-api []
  ;; Load the actual CLI, excluding only its terminal invocation.
  (let [script (.getCanonicalFile (io/file "shard"))
        source (str/trimr (slurp script))
        ending "(apply -main *command-line-args*)"
        ns-symbol (gensym "shard_assurance_retention_")
        old (System/getProperty "babashka.file")]
    (assert (str/ends-with? source ending))
    (try
      (System/setProperty "babashka.file" (str script))
      (binding [*ns* (create-ns ns-symbol)]
        (load-string (subs source 0 (- (count source) (count ending)))))
      (into {} (for [name '[parse-run-options! finish-completed-run! command!]]
                 [name (ns-resolve ns-symbol name)]))
      (finally
        (if old (System/setProperty "babashka.file" old)
            (System/clearProperty "babashka.file"))))))

(deftest managed-baskets-retained-after-verified-completion
  (let [{parse 'parse-run-options! finish 'finish-completed-run!
         command 'command!} (runner-api)
        managed (parse ["--workers" "6" "--assurance-run" "/fixture/run.edn"])
        ordinary (parse ["--workers" "6" "--scope" "all"])
        calls (atom [])
        result (atom nil)
        root "/fixture" run "/fixture/.ygg/runs/run-test"
        outcome (fn [status] {:run run :report {:overall status}})]
    (with-redefs-fn {command (fn [root argv] (swap! calls conj [root argv]))}
      (fn []
        (doseq [[status exit] [[:pass 0] [:fail 1]]]
          (reset! calls [])
          (let [output (with-out-str (reset! result (finish root managed (outcome status))))]
            (is (= exit @result))
            (is (str/includes? output (str "SHARD RETAINED " run)))
            (is (empty? @calls)))
          (let [output (with-out-str (reset! result (finish root ordinary (outcome status))))]
            (is (= exit @result))
            (is (str/includes? output (str "SHARD CLEANED " run)))
            (is (= [[root ["ygg" "clean"]]] @calls))))
        (reset! calls [])
        (doseq [opts [managed ordinary]]
          (is (thrown? Exception (finish root opts (outcome :incomplete)))))
        (is (empty? @calls))))))
