(ns shard.assurance-selection-test
  (:require [clojure.edn :as edn]
            [clojure.test :refer [deftest is]]
            [shard.assurance-selection :as assurance]))

(def head (apply str (repeat 40 "a")))
(def binding-data {:revision head :run-fingerprint "run" :plan-fingerprint "plan"})
(defn job [id]
  {:id (str (namespace id) "-" (name id)) :gate :jvm :runtime :jvm
   :unit {:type :gesso-assurance-job :profile-job-id id
          :run-fingerprint "run" :plan-fingerprint "plan"}
   :command ["clojure" "-M" "-m" "gesso.assurance.example.claim-profile-run" "prepared-job"
             (pr-str {:request {:profile-id :claim} :binding binding-data :job-id id})]})
(def inventory {:jobs [(job :claim-job/requirements) (job :claim-job/browser-framework)]
                :runtimes {:jvm {:execution :subprocess}}})
(defn read-input [s _] (edn/read-string s))
(defn verify [data] (assurance/verify-inventory! head data read-input))
(defn change-input [data i f]
  (update-in data [:jobs i :command 5] #(pr-str (f (edn/read-string %)))))

(deftest explicit-selection-only
  (let [opts (assurance/parse-selection! 2 nil nil nil {} ["/tmp/frozen run.edn"])]
    (is (= {:workers 2 :assurance-run "/tmp/frozen run.edn"} opts))
    (is (= ["bb" "assurance:managed-inventory" "/tmp/frozen run.edn"]
           (assurance/inventory-command opts)))
    (is (nil? (assurance/validate-selection! true opts)))
    (is (thrown? Exception (assurance/validate-selection! false opts)))
    (doseq [[k v] [[:scope "all"] [:namespace "a"] [:path "test"]
                   [:inventory-command ["true"]] [:hard-timeout-ms 10]
                   [:soft-timeout-ms 10] [:timeout-factor 2]]]
      (is (thrown? Exception (assurance/validate-selection! true (assoc opts k v))))))
  (doseq [[n scope path namespace timeouts args]
          [[nil nil nil nil {} ["run.edn"]]
           [2 "jvm" nil nil {} ["run.edn"]]
           [2 nil "test" nil {} ["run.edn"]]
           [2 nil nil "model" {} ["run.edn"]]
           [2 nil nil nil {:hard-timeout-ms 1000} ["run.edn"]]
           [2 nil nil nil {} []]
           [2 nil nil nil {} ["run.edn" "--scope"]]
           [2 nil nil nil {} ["--inventory"]]
           [2 nil nil nil {} [""]]]]
    (is (thrown? Exception (assurance/parse-selection! n scope path namespace timeouts args)))))

(deftest exact-prepared-wrapper-and-frozen-run
  (is (nil? (verify inventory)))
  (doseq [bad [(assoc inventory :jobs [])
               (assoc-in inventory [:jobs 0 :command 4] "job")
               (assoc-in inventory [:jobs 0 :command] ["bb" "script/gesso_test.clj" "gate:prepared" "jvm"])
               (assoc-in inventory [:jobs 0 :gate] :integrity)
               (assoc-in inventory [:jobs 0 :id] "foreign")
               (assoc-in inventory [:jobs 0 :unit :type] :gesso-gate)
               (assoc-in inventory [:runtimes :jvm :execution] :persistent-jvm)
               (change-input inventory 0 #(assoc-in % [:binding :revision] "old"))
               (change-input inventory 0 #(assoc % :job-id :claim-job/foreign))
               (change-input inventory 0 #(assoc-in % [:binding :run-fingerprint] "foreign"))
               (change-input inventory 0 #(assoc-in % [:binding :plan-fingerprint] "foreign"))
               (change-input inventory 1 #(assoc % :request {:profile-id :other}))
               (change-input inventory 1 #(assoc-in % [:binding :other] true))
               (change-input inventory 0 #(assoc % :extra true))]]
    (is (thrown? Exception (verify bad)))))
