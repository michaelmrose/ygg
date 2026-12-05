(ns shard.runtime.pid-namespace
  "Pin the init process of an admitted child PID namespace until retirement.
   This covers namespace descendants, not arbitrary host processes."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [shard.runtime.namespace-custody :as custody])
  (:import [java.lang ProcessBuilder$Redirect]
           [java.util.concurrent TimeUnit]))

(def ^:private watcher-script
  (str "import os, select, signal, sys\n"
       "owner_pid, pid, ticks, pgid, inner = map(int, sys.argv[1:])\n"
       "os.setsid()\n"
       "assert os.getppid() == owner_pid\n"
       "owner = os.pidfd_open(owner_pid)\n"
       "assert os.getppid() == owner_pid\n"
       "def details(pid):\n"
       "    with open('/proc/%d/stat' % pid) as f: row = f.read().rsplit(')', 1)[1].split()\n"
       "    with open('/proc/%d/status' % pid) as f:\n"
       "        ids = next(x for x in f if x.startswith('NSpid:')).split()[1:]\n"
       "    return (int(row[1]), int(row[2]), int(row[19]), tuple(map(int, ids)), os.readlink('/proc/%d/ns/pid' % pid))\n"
       "def alive(fd):\n"
       "    p = select.poll(); p.register(fd, select.POLLIN)\n"
       "    return not p.poll(0)\n"
       "target = os.pidfd_open(pid)\n"
       "try:\n"
       "    original = details(pid)\n"
       "    ns = original[4]\n"
       "    assert original[1:3] == (pgid, ticks) and original[3][0] == pid and original[3][-1] == inner\n"
       "    assert len(original[3]) > 1 and ns != os.readlink('/proc/self/ns/pid')\n"
       "    current, row = pid, original\n"
       "    for _ in range(256):\n"
       "        if row[3][-1] == 1: break\n"
       "        current = row[0]; assert current > 0\n"
       "        row = details(current); assert row[4] == ns and row[3][0] == current\n"
       "    else: raise RuntimeError('No namespace init ancestor')\n"
       "    init = os.pidfd_open(current)\n"
       "    try:\n"
       "        assert alive(init) and details(current) == row\n"
       "        assert alive(target) and details(pid) == original\n"
       "        def terminate():\n"
       "            try: signal.pidfd_send_signal(init, signal.SIGKILL)\n"
       "            except ProcessLookupError: pass\n"
       "        poll = select.poll(); poll.register(init, select.POLLIN)\n"
       "        poll.register(owner, select.POLLIN); poll.register(0, select.POLLHUP | select.POLLIN)\n"
       "        try: print('READY %d %d %s' % (current, row[2], ns), flush=True)\n"
       "        except BrokenPipeError: terminate()\n"
       "        outcome = 0\n"
       "        while True:\n"
       "            events = dict(poll.poll())\n"
       "            if events.get(init, 0) & select.POLLIN: sys.exit(outcome)\n"
       "            if owner in events or 0 in events:\n"
       "                if owner not in events and os.read(0, 1) not in (b'K', b''): outcome = 2\n"
       "                terminate()\n"
       "                poll.unregister(0); poll.unregister(owner)\n"
       "    finally: os.close(init)\n"
       "finally: os.close(target); os.close(owner)\n"))

(defn cancel! [{:keys [^Process process cancelled? reader]}]
  (when cancelled? (reset! cancelled? true))
  (when process
    (.close (.getOutputStream process))
    ;; EOF requests fail-closed retirement. Never kill the only helper
    ;; holding the init pidfd merely because retirement is taking longer.
    (when-not (.waitFor process 3 TimeUnit/SECONDS)
      (throw (ex-info "Cancelled namespace watcher has not retired"
                      {:reason :namespace-termination-unverified}))))
  (when reader (.close reader)))

(defn watch!
  "Start a host helper holding a pidfd to the namespace init of the already
   attested JVM. No numeric signalling or host-namespace fallback."
  [{:keys [pid start-ticks pgid namespace-pid]}]
  (let [builder (doto (ProcessBuilder. ^java.util.List
                       ["python3" "-I" "-c" watcher-script
                        (str (.pid (java.lang.ProcessHandle/current))) (str pid)
                        (str start-ticks) (str pgid) (str namespace-pid)])
                  (.redirectError ProcessBuilder$Redirect/INHERIT))
        process (.start builder)
        watcher {:process process :cancelled? (atom false)}]
    (try
      (let [reader (io/reader (.getInputStream process))
            ready (future (.readLine reader))
            line (deref ready 3000 nil)
            [_ init ticks ns-id] (when (string? line)
                                   (re-matches #"READY ([1-9][0-9]*) ([0-9]+) (pid:\[[0-9]+\])" line))]
        (when-not (and init (.isAlive process))
          (throw (ex-info "Cannot pin admitted PID namespace init" {:pid pid})))
        (assoc watcher :reader reader :init-pid (Long/parseLong init)
                       :init-start-ticks ticks :namespace ns-id :custody (atom nil)))
      (catch Throwable t
        (try (cancel! watcher)
             (catch Throwable cleanup
               (when-not (identical? cleanup t) (.addSuppressed cleanup t))))
        (throw t)))))

(defn verify-terminated!
  "Only exit zero from the original watcher establishes init retirement.
   Cancellation and missing observation cannot establish termination."
  [{:keys [^Process process cancelled? reader] :as watcher}]
  (when-not (and process cancelled? (not @cancelled?) (:init-pid watcher)
                 (.waitFor process 2 TimeUnit/SECONDS)
                 (zero? (.exitValue process))
                 (not @cancelled?))
    (throw (ex-info "Admitted PID namespace init retirement unverified"
                    {:reason :namespace-termination-unverified})))
  (when-let [record (some-> (:custody watcher) deref)] (custody/retire! record))
  (when reader (.close reader))
  (select-keys watcher [:init-pid :init-start-ticks :namespace]))

(def ^:private gate-script
  ;; The host owns the only write end. EOF or a wrong byte never runs payload.
  (str "import os, sys\n"
       "if os.read(0, 1) != b'\\x01': sys.exit(125)\n"
       "os.execvp(sys.argv[2], sys.argv[2:])\n"))

(defn gate-command [token command]
  (into ["python3" "-I" "-c" gate-script token] command))

(defn gate-member? [{:keys [pid ns-pids base]} token]
  (and (> (count ns-pids) 1)
       (try
         (= (gate-command token [])
            (vec (take 5 (str/split (java.nio.file.Files/readString
                                                (.resolve ^java.nio.file.Path base "cmdline")) #"\u0000"))))
         (catch java.nio.file.NoSuchFileException _ false))))

(defn release! [^Process process watcher]
  (when-not (and (.isAlive process) watcher (not @(:cancelled? watcher))
                 (.isAlive ^Process (:process watcher)))
    (throw (ex-info "Subprocess namespace gate is not admitted" {})))
  ;; Registration must precede release, even if the worker dies immediately.
  (locking watcher
    (when-let [binding (:custody watcher)]
      (when @binding (throw (ex-info "Namespace gate already registered" {})))
      (reset! binding (custody/register! watcher (.pid process))))
    (with-open [stream (.getOutputStream process)]
      (.write stream 1)
      (.flush stream))))

(defn force-terminate!
  "Request SIGKILL of the original pinned namespace init, never a numeric
   PID. A request is not termination evidence: wait for the watcher."
  [{:keys [^Process process cancelled?] :as watcher}]
  (when-not (and process cancelled? (not @cancelled?) (:init-pid watcher))
    (throw (ex-info "No admitted namespace watcher for forced termination"
                    {:reason :namespace-termination-unverified})))
  (locking watcher
    (when (.isAlive process)
      (try
        (let [stream (.getOutputStream process)]
          (.write stream 75)
          (.flush stream))
        (catch java.io.IOException _
          ;; A natural exit can close the pipe before the request arrives.
          ;; Only the retained watcher's verified exit can settle the race.
          nil)))
    (verify-terminated! watcher)))
