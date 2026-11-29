(ns shard.job-abort-test
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.java.io :as io]
            [clojure.edn :as edn]
            [shard.job-abort :as abort])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def dispatch {:inventory-sha256 "inventory" :id "a" :runtime :jvm
               :worker-id "worker-a" :started-at "2026-01-01T00:00:00Z"
               :timeout-ms 10000})
(def crossing (assoc dispatch :soft-deadline-ms 5000 :elapsed-ms 5000))
(def intent {:selection 1 :dispatch dispatch})
(def request (assoc intent :format :shard/job-abort-request :version 1
                           :requested-at "2026-01-01T00:00:05Z"))
(defn sample [elapsed completion]
  {:elapsed-ns (* 1000000 elapsed)
   :completion-ns (when completion (* 1000000 completion))})

(deftest arbitration-order
  (doseq [[elapsed completion interrupted? expected ack]
          [[6000 nil false :abort-accepted :accepted]
           [9999 nil false :abort-accepted :accepted]
           [10000 nil false :timed-out :already-terminal]
           [10001 nil false :timed-out :already-terminal]
           [6000 5999 false :completed :already-terminal]
           [11000 9999 false :completed :already-terminal]
           [10000 10000 false :timed-out :already-terminal]
           [6000 nil true :interrupted :rejected]]]
    (is (= {:outcome expected :ack ack}
           (abort/choose dispatch crossing request
                         (assoc (sample elapsed completion) :interrupted? interrupted?))))))

(deftest mismatched-identity-and-missing-crossing-never-abort
  (doseq [d [(assoc dispatch :id "other")
             (assoc dispatch :runtime :node)
             (assoc dispatch :worker-id "replacement")
             (assoc dispatch :inventory-sha256 "other")
             (assoc dispatch :started-at "2026-01-01T00:00:01Z")
             (assoc dispatch :timeout-ms 12000)]]
    (is (= {:outcome :pending :ack :rejected}
           (abort/choose dispatch crossing (assoc request :dispatch d) (sample 6000 nil)))))
  (doseq [c [nil (assoc crossing :worker-id "replacement")
             (assoc crossing :elapsed-ms 10000)
             (assoc crossing :soft-deadline-ms 7000)]]
    (is (= {:outcome :pending :ack :rejected}
           (abort/choose dispatch c request (sample 6000 nil)))))
  (is (= {:outcome :pending :ack :rejected}
         (abort/choose dispatch crossing request (sample 4999 nil))))
  (is (= {:outcome :pending :ack nil}
         (abort/choose dispatch crossing nil (sample 6000 nil)))))

(defn- with-claim [f]
  (let [dir (.toFile (Files/createTempDirectory "shard-abort-test"
                                               (make-array FileAttribute 0)))]
    (try (f dir)
         (finally (doseq [file (reverse (file-seq dir))] (.delete file))))))

(deftest immutable-request-and-accepted-decision
  (with-claim
    (fn [claim]
      (let [first-request (abort/publish-request! claim intent)
            repeat-request (abort/publish-request! claim intent)
            conflicting (abort/publish-request! claim (assoc intent :selection 2))
            state (abort/decision-state)
            first-choice (abort/decide! state claim dispatch crossing #(sample 6000 nil))
            ack-file (io/file claim "abort-ack.edn")
            ack (edn/read-string (slurp ack-file))]
        (is (= :published (:status first-request)))
        (is (= :duplicate (:status repeat-request)))
        (is (= :conflict (:status conflicting)))
        (is (= (:request first-request) (:request repeat-request)
               (:request conflicting) (abort/read-request! claim) (:request ack)))
        (is (= :accepted (:decision ack)))
        (is (= :abort-accepted (:outcome first-choice)))
        ;; Teardown may run past the original deadline; the decision does
        ;; not mutate, and the second sample must not even be consulted.
        (is (= first-choice (abort/decide! state claim dispatch crossing
                                          #(throw (Exception. "terminal")))))
        (is (= ack (edn/read-string (slurp ack-file))))))))

(deftest stale-and-completion-acknowledgements
  (with-claim
    (fn [claim]
      (abort/publish-request! claim (assoc-in intent [:dispatch :worker-id] "old"))
      (let [state (abort/decision-state)
            ack-file (io/file claim "abort-ack.edn")]
        (is (= {:outcome :pending :ack :rejected}
               (abort/decide! state claim dispatch crossing #(sample 6000 nil))))
        (let [ack (slurp ack-file)]
          (is (= :rejected (:decision (edn/read-string ack))))
          (is (= {:outcome :completed :ack nil}
                 (abort/decide! state claim dispatch crossing #(sample 7000 6999))))
          (is (= ack (slurp ack-file)))))))
  (with-claim
    (fn [claim]
      (abort/publish-request! claim intent)
      (is (= {:outcome :completed :ack :already-terminal}
             (abort/decide! (abort/decision-state) claim dispatch crossing
                            #(sample 6000 5999))))
      (is (= :already-terminal
             (:decision (edn/read-string (slurp (io/file claim "abort-ack.edn")))))))))

(deftest malformed-artifact-is-not-permission
  (with-claim
    (fn [claim]
      (spit (io/file claim "abort-request.edn") (str (pr-str request) " {}"))
      (is (thrown? Exception (abort/read-request! claim)))
      (is (not (.exists (io/file claim "abort-ack.edn")))))))

(deftest reconciled-abort-states-and-conflicts
  (with-claim
    (fn [claim]
      (abort/publish-request! claim intent)
      (let [reconcile (fn [result timeout? scope pid]
                        (abort/reconcile! (abort/read-evidence! claim)
                                          dispatch crossing result timeout? scope pid))
            passed {:status :passed :duration-ms 8000}
            aborted {:status :aborted :duration-ms 8000}
            proof {:status :verified :mode :forced :scope :subprocess-group
                   :pid 123 :process-group 123 :exit-code 143}]
        (is (= :requested (:state (reconcile nil false :subprocess-group 123))))
        (is (= :late-request (:state (reconcile passed false :subprocess-group 123))))
        (is (thrown? Exception (reconcile aborted false :subprocess-group 123)))
        (abort/decide! (abort/decision-state) claim dispatch crossing #(sample 6000 nil))
        (is (= :accepted-unverified (:state (reconcile nil false :subprocess-group 123))))
        (is (thrown? Exception (reconcile passed false :subprocess-group 123)))
        (is (thrown? Exception (reconcile nil true :subprocess-group 123)))
        (abort/publish-termination! claim 8000 proof)
        (is (= :terminated-without-receipt (:state (reconcile nil false :subprocess-group 123))))
        (let [summary (reconcile aborted false :subprocess-group 123)]
          (is (= :aborted (:state summary)))
          (is (= 123 (:termination-process-group summary))))
        (is (thrown? Exception (reconcile aborted false :subprocess-group 124)))
        (is (thrown? Exception (reconcile aborted false :admitted-process-group nil)))
        (is (thrown? Exception (reconcile (assoc aborted :duration-ms 8001)
                                         false :subprocess-group 123)))
        (let [f (io/file claim "abort-ack.edn")
              record (edn/read-string (slurp f))]
          (spit f (pr-str (assoc record :elapsed-ns 10000000000)))
          (is (thrown? Exception (reconcile aborted false :subprocess-group 123))))))))

(deftest admitted-jvm-abort-retains-verified-group-in-summary
  (with-claim
    (fn [claim]
      (abort/publish-request! claim intent)
      (abort/decide! (abort/decision-state) claim dispatch crossing #(sample 6000 nil))
      (let [proof {:status :verified :mode :forced :scope :admitted-process-group
                   :pid 123 :process-group 123 :exit-code 143
                   :worker-id (:worker-id dispatch) :session-id "session"
                   :runtime-fingerprint (apply str (repeat 64 "a"))
                   :seq 1 :verified-at "2026-01-01T00:00:08Z"}
            oversized (assoc proof :pid 2147483648 :process-group 2147483648)]
        (is (thrown? Exception (abort/publish-termination! claim 8000 oversized)))
        (abort/publish-termination! claim 8000 proof)
        (let [summary (abort/reconcile! (abort/read-evidence! claim)
                                        dispatch crossing
                                        {:status :aborted :duration-ms 8000}
                                        false :admitted-process-group nil)]
          (is (= :aborted (:state summary)))
          (is (= :admitted-process-group (:termination-scope summary)))
          (is (= 123 (:termination-process-group summary))))))))
