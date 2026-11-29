(ns shard.job-abort
  "Job-local abort request and decision protocol. The worker owns the
  terminal decision; neither request nor acknowledgement proves teardown."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [shard.prompt-broker :as broker])
  (:import [java.io PushbackReader StringReader]
           [java.nio.file Files LinkOption FileAlreadyExistsException]
           [java.time Instant]
           [java.util UUID]))

(def ^:private no-follow (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))
(def ^:private binding-keys
  #{:inventory-sha256 :id :runtime :worker-id :started-at :timeout-ms})

(defn- refuse! [message data]
  (throw (ex-info message data)))

(defn- instant? [value]
  (and (string? value)
       (try (Instant/parse value) true (catch Exception _ false))))

(defn- nonblank? [x] (and (string? x) (not (str/blank? x))))

(defn valid-dispatch? [d]
  (and (map? d)
       (= binding-keys (set (keys d)))
       (nonblank? (:inventory-sha256 d))
       (string? (:id d))
       (boolean (re-matches #"[A-Za-z0-9][A-Za-z0-9._-]{0,127}" (:id d)))
       (keyword? (:runtime d))
       (nonblank? (:worker-id d))
       (instant? (:started-at d))
       (integer? (:timeout-ms d))
       (pos? (:timeout-ms d))))

(defn valid-request? [r]
  (and (map? r)
       (= #{:format :version :dispatch :selection :requested-at} (set (keys r)))
       (= :shard/job-abort-request (:format r))
       (= 1 (:version r))
       (valid-dispatch? (:dispatch r))
       (integer? (:selection r))
       (pos? (:selection r))
       (instant? (:requested-at r))))

(defn- checked-claim! [claim]
  (let [p (.toPath (io/file claim))]
    (when-not (Files/isDirectory p no-follow)
      (refuse! "Unsafe or missing abort claim directory" {:claim (str claim)}))
    p))

(defn- read-artifact! [claim name]
  (let [p (.resolve (checked-claim! claim) name)]
    (when (Files/exists p no-follow)
      (when-not (Files/isRegularFile p no-follow)
        (refuse! "Unsafe job abort artifact" {:path (str p)}))
      (when (> (Files/size p) 16384)
        (refuse! "Oversized job abort artifact" {:path (str p)}))
      (with-open [reader (PushbackReader. (StringReader. (slurp (.toFile p))))]
        (let [value (edn/read {:eof ::eof} reader)]
          (when (or (not (map? value)) (not= ::eof (edn/read {:eof ::eof} reader)))
            (refuse! "Expected one EDN abort artifact" {:path (str p)}))
          value)))))

(defn- publish-once! [claim name value]
  ;; The complete artifact becomes visible atomically and cannot replace an
  ;; existing request or acknowledgement. All files live outside the clone.
  (let [dir (checked-claim! claim)
        dest (.resolve dir name)
        tmp (.resolve dir (str "." name "." (UUID/randomUUID) ".tmp"))]
    (try
      (spit (.toFile tmp) (pr-str value))
      (try
        (Files/createLink dest tmp)
        :published
        (catch FileAlreadyExistsException _ :exists))
      (finally (Files/deleteIfExists tmp)))))

(defn read-request! [claim]
  (when-some [r (read-artifact! claim "abort-request.edn")]
    (when-not (valid-request? r)
      (refuse! "Invalid job abort request" {:claim (str claim)}))
    r))

(defn publish-request!
  "Coordinator-only, after checking the current validated soft crossing.
  A repeated selection/dispatch is idempotent; a conflicting request cannot
  replace the first one. Timestamps are descriptive, not deadline clocks."
  [claim intent]
  (let [r (assoc intent :format :shard/job-abort-request :version 1
                        :requested-at (str (Instant/now)))]
    (when-not (valid-request? r)
      (refuse! "Invalid job abort intent" {:intent intent}))
    (if (= :published (publish-once! claim "abort-request.edn" r))
      {:status :published :request r}
      (let [existing (read-request! claim)]
        (if (= intent (select-keys existing [:dispatch :selection]))
          {:status :duplicate :request existing}
          {:status :conflict :request existing})))))

(defn choose
  "Pure worker-side arbitration using dispatch-relative monotonic nanoseconds.
  completion-ns is nil unless a completion has already been observed, and is
  the actual observed completion offset, not the time an answer was read.
  A validated request must match both the active start and a soft crossing.
  Worker interruption remains distinct and never becomes operator abort."
  [dispatch crossing request {:keys [elapsed-ns completion-ns interrupted?]}]
  (when-not (and (valid-dispatch? dispatch)
                 (integer? elapsed-ns) (<= 0 elapsed-ns)
                 (or (nil? completion-ns)
                     (and (integer? completion-ns) (<= 0 completion-ns elapsed-ns))))
    (refuse! "Invalid worker abort decision sample" {:dispatch dispatch}))
  (let [hard-ns (*' 1000000 (:timeout-ms dispatch))
        eligible? (and (valid-request? request)
                       (= dispatch (:dispatch request))
                       (= dispatch (broker/dispatch-ticket crossing))
                       (integer? (:soft-deadline-ms crossing))
                       (integer? (:elapsed-ms crossing))
                       (<= 0 (:soft-deadline-ms crossing) (:elapsed-ms crossing))
                       (< (:elapsed-ms crossing) (:timeout-ms dispatch))
                       (<= (*' 1000000 (:elapsed-ms crossing)) elapsed-ns))
        outcome (cond
                  interrupted? :interrupted
                  (and completion-ns (< completion-ns hard-ns)) :completed
                  (>= elapsed-ns hard-ns) :timed-out
                  eligible? :abort-accepted
                  :else :pending)]
    {:outcome outcome
     :ack (when request
            (case outcome
              :abort-accepted :accepted
              :pending :rejected
              :interrupted :rejected
              :already-terminal))}))

(defn- acknowledge! [claim request dispatch sample choice]
  (let [record {:format :shard/job-abort-ack :version 1
                :request request :dispatch dispatch
                :decision (:ack choice) :outcome (:outcome choice)
                :elapsed-ns (:elapsed-ns sample)
                :completion-ns (:completion-ns sample)
                :decided-at (str (Instant/now))}]
    (when-not (= :published (publish-once! claim "abort-ack.edn" record))
      (let [existing (read-artifact! claim "abort-ack.edn")]
        (when-not (= (dissoc existing :decided-at) (dissoc record :decided-at))
          (refuse! "Conflicting job abort acknowledgement" {:claim (str claim)}))))
    record))

(defn decision-state []
  ;; Exactly one worker wait loop owns this state for a single dispatch.
  (atom {:terminal nil :request-handled? false}))

(defn decide!
  "Staged worker wait-loop seam. Read a request, then sample completion and
  monotonic time AFTER the filesystem read. A terminal choice is latched;
  later polls cannot reclassify an accepted abort as a timeout. A rejected
  request is acknowledged once while normal execution continues. A malformed
  artifact is an infrastructure error, never permission to abort. The caller
  must provide an already validated soft crossing and a fresh sample, and
  must perform verified teardown separately."
  [state claim dispatch crossing sample!]
  (locking state
    (if-let [terminal (:terminal @state)]
      terminal
      (let [request (when-not (:request-handled? @state) (read-request! claim))
            sample (sample!)
            choice (choose dispatch crossing request sample)
            terminal? (not= :pending (:outcome choice))]
        (when request
          (acknowledge! claim request dispatch sample choice)
          (swap! state assoc :request-handled? true))
        (when terminal?
          (swap! state assoc :terminal choice))
        choice))))

(defn- accepted-ack? [ack request dispatch]
  (and (map? ack)
       (= :shard/job-abort-ack (:format ack))
       (= 1 (:version ack))
       (valid-request? request)
       (= request (:request ack))
       (= dispatch (:dispatch ack) (:dispatch request))
       (= :accepted (:decision ack))
       (= :abort-accepted (:outcome ack))
       (nil? (:completion-ns ack))
       (integer? (:elapsed-ns ack))
       (<= 0 (:elapsed-ns ack))
       (< (:elapsed-ns ack) (*' 1000000 (:timeout-ms dispatch)))
       (instant? (:decided-at ack))))

(defn- group-proof? [proof dispatch]
  (and (map? proof)
       (= :verified (:status proof))
       (= :forced (:mode proof))
       (integer? (:pid proof)) (<= 1 (:pid proof) 2147483647)
       (= (:pid proof) (:process-group proof))
       (integer? (:exit-code proof))
       (case (:scope proof)
         :subprocess-group true
         :admitted-process-group
         (and (= (:worker-id dispatch) (:worker-id proof))
              (nonblank? (:session-id proof))
              (nonblank? (:runtime-fingerprint proof))
              (instant? (:verified-at proof))
              (integer? (:seq proof)) (pos? (:seq proof)))
         false)))

(defn publish-termination!
  "Called only by the worker AFTER verifying its owned group/session is dead.
  A durable accepted acknowledgement alone cannot authorize a result."
  [claim duration-ms proof]
  (let [request (read-request! claim)
        ack (read-artifact! claim "abort-ack.edn")
        dispatch (:dispatch request)]
    (when-not (and (accepted-ack? ack request dispatch)
                   (group-proof? proof dispatch)
                   (integer? duration-ms)
                   (<= (quot (:elapsed-ns ack) 1000000) duration-ms))
      (refuse! "Abort termination lacks bound acceptance or verified process evidence"
               {:claim (str claim)}))
    (let [record {:format :shard/job-abort-termination :version 1
                  :dispatch dispatch :request request :ack ack
                  :duration-ms duration-ms :proof proof
                  :verified-at (str (Instant/now))}]
      (when-not (= :published (publish-once! claim "abort-termination.edn" record))
        (refuse! "Abort termination already published" {:claim (str claim)}))
      record)))

(defn verified-receipt?
  "Initial receipt guard. Full report reconciliation (including crossing,
  runtime-specific proof binding and nonterminal request/ack presentation)
  belongs to the next revision. This does not itself inspect live processes."
  [claim dispatch duration-ms]
  (let [request (read-request! claim)
        ack (read-artifact! claim "abort-ack.edn")
        record (read-artifact! claim "abort-termination.edn")]
    (boolean
     (and (accepted-ack? ack request dispatch)
          (= :shard/job-abort-termination (:format record))
          (= 1 (:version record))
          (= dispatch (:dispatch record))
          (= request (:request record))
          (= ack (:ack record))
          (integer? duration-ms)
          (= duration-ms (:duration-ms record))
          (<= (quot (:elapsed-ns ack) 1000000) duration-ms)
          (instant? (:verified-at record))
          (group-proof? (:proof record) dispatch)))))

(defn read-evidence!
  "Read immutable evidence in reverse publication order. Concurrent
  publication may be absent; child evidence must have earlier parents."
  [claim]
  (let [termination (read-artifact! claim "abort-termination.edn")
        ack (read-artifact! claim "abort-ack.edn")
        request (read-request! claim)]
    (when (or termination ack request)
      {:request request :ack ack :termination termination})))

(defn- valid-ack? [ack request dispatch crossing]
  (and (map? ack)
       (= #{:format :version :request :dispatch :decision :outcome
            :elapsed-ns :completion-ns :decided-at} (set (keys ack)))
       (= :shard/job-abort-ack (:format ack))
       (= 1 (:version ack))
       (valid-request? request)
       (= request (:request ack))
       (valid-dispatch? dispatch)
       (= dispatch (:dispatch ack))
       (instant? (:decided-at ack))
       (integer? (:elapsed-ns ack))
       (<= 0 (:elapsed-ns ack))
       (or (nil? (:completion-ns ack))
           (and (integer? (:completion-ns ack))
                (<= 0 (:completion-ns ack) (:elapsed-ns ack))))
       (= {:outcome (:outcome ack) :ack (:decision ack)}
          (choose dispatch crossing request
                  {:elapsed-ns (:elapsed-ns ack)
                   :completion-ns (:completion-ns ack)
                   :interrupted? (= :interrupted (:outcome ack))}))))

(defn reconcile!
  "Validate a snapshot against independent start, crossing, receipt and
  execution mode. Subprocess termination must match the recorded session
  PID. Reconciliation is not a live-process or cleanup authorization."
  [evidence dispatch crossing result timeout? expected-scope expected-pid]
  (let [{:keys [request ack termination]} evidence
        status (:status result)
        accepted? (= :accepted (:decision ack))]
    (when-not (and
                (or (not evidence)
                    (and (valid-request? request)
                         (valid-dispatch? dispatch)
                         (= (:id dispatch) (get-in request [:dispatch :id]))
                         (or (nil? ack) (valid-ack? ack request dispatch crossing))))
                (or (nil? termination)
                    (and accepted?
                         (= #{:format :version :dispatch :request :ack
                              :duration-ms :proof :verified-at} (set (keys termination)))
                         (= :shard/job-abort-termination (:format termination))
                         (= 1 (:version termination))
                         (= dispatch (:dispatch termination))
                         (= request (:request termination))
                         (= ack (:ack termination))
                         (integer? (:duration-ms termination))
                         (<= (quot (:elapsed-ns ack) 1000000) (:duration-ms termination))
                         (instant? (:verified-at termination))
                         (group-proof? (:proof termination) dispatch)
                         (= expected-scope (get-in termination [:proof :scope]))
                         (or (not= expected-scope :subprocess-group)
                             (and (integer? expected-pid) (pos? expected-pid)
                                  (= expected-pid (get-in termination [:proof :pid]))))))
                (or (not accepted?) (not timeout?))
                (or (not accepted?) (nil? result) (= :aborted status))
                (or (not= :aborted status)
                    (and termination (= (:duration-ms termination) (:duration-ms result))))
                (or (nil? termination) (nil? result) (= :aborted status))
                (or (nil? result) (not= :interrupted (:outcome ack)))
                (or (nil? result) (not= :timed-out (:outcome ack))
                    (= :timed-out status))
                (or (nil? result) (not= :completed (:outcome ack))
                    (#{:passed :failed :execution-error} status)))
      (refuse! "Inconsistent job abort evidence or receipt"
               {:id (:id dispatch) :status status}))
    (when evidence
      (cond-> {:state (cond
                        (= :aborted status) :aborted
                        termination :terminated-without-receipt
                        accepted? :accepted-unverified
                        (= :rejected (:decision ack)) :rejected
                        (= :already-terminal (:decision ack)) :already-terminal
                        result :late-request
                        timeout? :late-request
                        :else :requested)
               :selection (:selection request)
               :requested-at (:requested-at request)}
        ack (assoc :decision (:decision ack) :decision-outcome (:outcome ack)
                   :decision-elapsed-ns (:elapsed-ns ack))
        termination (assoc :termination-scope (get-in termination [:proof :scope])
                           :termination-process-group (get-in termination [:proof :process-group])
                           :termination-verified-at (:verified-at termination))))))
