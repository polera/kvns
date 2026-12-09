(ns kvns.db
  (:require [clojure.string :as str]
            [clojure.tools.logging :as log]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [jepsen.db :as db]
            [jepsen.nemesis :as nemesis]
            [slingshot.slingshot :refer [try+]])
  (:import (io.lettuce.core ClientOptions RedisClient RedisConnectionException RedisCommandTimeoutException
                            RedisURI$Builder SocketOptions)
           (io.lettuce.core.api StatefulRedisConnection)
           (io.lettuce.core.api.sync RedisCommands)
           (io.lettuce.core.protocol ProtocolVersion)
           (java.net ConnectException InetAddress InetSocketAddress Socket URI URLConnection)
           (java.time Duration)))

(def port 6480)
(def ^:private metrics-port 9090)
(def ^:private binary "/usr/local/bin/kvns")
(def ^:private data-dir "/data/kvns/jepsen")
(def ^:private run-dir "/run/kvns-jepsen")
(def ^:private pid-file (str run-dir "/kvns.pid"))
(def ^:private log-dir "/var/log/kvns-jepsen")
(def ^:private log-file (str log-dir "/kvns.log"))
(def ^:private artifacts ["kvns.log" "configuration.edn" "initial.edn" "initial.metrics" "final.edn" "final.metrics"])
(def ^:private timeout (Duration/ofMillis 750))

(defn- server-env [{:keys [persistence]}]
  {:KVNS_HOST "0.0.0.0"
   :KVNS_PORT (str port)
   :KVNS_METRICS_HOST "0.0.0.0"
   :KVNS_METRICS_PORT (str metrics-port)
   :KVNS_CLUSTER_ENABLED "false"
   :KVNS_REPLICAOF ""
   :KVNS_REQUIREPASS ""
   :KVNS_EVICTION_POLICY "none"
   :KVNS_MEMORY_LIMIT "128mb"
   :KVNS_PERSIST_PATH ""
   :KVNS_DATA_DIR (if (= :off persistence) "off" data-dir)
   :KVNS_WAL_SYNC (if (= :off persistence) "buffer" (name persistence))
   :RUST_LOG "info"})

(defn- artifact! [filename content]
  (c/exec :printf "%s" content :> (str log-dir "/" filename)))

(defn- wait-for! [seconds failure description pred]
  (let [deadline (+ (System/nanoTime) (* seconds 1000000000))]
    (loop []
      (if-let [result (pred)]
        result
        (if (< (System/nanoTime) deadline)
          (do (Thread/sleep 100) (recur))
          (throw (ex-info description failure)))))))

(defn- recorded-pid []
  (when (cu/file? pid-file)
    (let [pid (parse-long (c/exec :cat pid-file))]
      (if (and pid (< 1 pid))
        pid
        (throw (ex-info "Invalid kvns PID file" {:path pid-file}))))))

(defn- kvns-pid? [pid]
  (try+
    (= binary (c/exec :readlink (str "/proc/" pid "/exe")))
    (catch [:type :jepsen.control/nonzero-exit :exit 1] _
      false)))

(defn- live-pid []
  (when-let [pid (recorded-pid)]
    (when (kvns-pid? pid) pid)))

(defn- endpoint-refuses? [{:keys [data-host]}]
  (with-open [socket (Socket.)]
    (try
      (.connect socket (InetSocketAddress. ^String data-host (int port)) 750)
      false
      (catch ConnectException _ true))))

(defn- redis-client ^RedisClient [{:keys [data-host]}]
  (let [uri (-> (RedisURI$Builder/redis data-host port)
                (.withTimeout timeout)
                (.build))]
    (doto (RedisClient/create uri)
      (.setOptions (-> (ClientOptions/builder)
                       (.protocolVersion ProtocolVersion/RESP2)
                       (.autoReconnect false)
                       (.socketOptions (-> (SocketOptions/builder)
                                           (.connectTimeout timeout)
                                           (.build)))
                       (.build))))))

(defn- server-status [^RedisClient client]
  (with-open [^StatefulRedisConnection conn (.connect client)]
    (let [^RedisCommands commands (.sync conn)]
      {:ping (.ping commands)
       :info (.info commands "replication")
       :dbsize (.dbsize commands)})))

(defn- probe-status! [test node]
  (let [client (redis-client test)]
    (try
      (wait-for! 15 {:node node :data-host (:data-host test)} "kvns did not become reachable"
                 #(try
                    (server-status client)
                    (catch RedisConnectionException _ nil)
                    (catch RedisCommandTimeoutException _ nil)))
      (finally
        (.shutdown client Duration/ZERO (Duration/ofSeconds 1))))))

(defn- record-status! [test filename status]
  (artifact! filename (pr-str (assoc status :endpoint [(:data-host test) port]))))

(defn- record-metrics! [{:keys [data-host]} filename]
  (try
    (let [uri (URI. "http" nil data-host metrics-port "/metrics" nil nil)
          ^URLConnection conn (.openConnection (.toURL uri))]
      (.setConnectTimeout conn 750)
      (.setReadTimeout conn 750)
      (with-open [stream (.getInputStream conn)]
        (artifact! filename (slurp stream))))
    (catch Exception e
      (log/warn e "Could not capture metrics" filename))))

(defn- check-address! [{:keys [data-host]} node]
  (let [addresses (set (str/split (c/exec :hostname :-I) #"\s+"))
        targets (map #(.getHostAddress ^InetAddress %) (InetAddress/getAllByName data-host))]
    (when-not (and (seq targets) (every? addresses targets))
      (throw (ex-info "Data endpoint must resolve directly to the SSH node"
                      {:node node :data-host data-host :targets targets :addresses addresses})))))

(defn- stop-process! []
  (when-let [pid (live-pid)]
    (c/exec :start-stop-daemon :--stop :--signal :KILL :--pidfile pid-file :--exec binary)
    (wait-for! 5 {:pid pid} "kvns process survived SIGKILL" #(not (kvns-pid? pid))))
  (c/exec :rm :-f pid-file))

(defn- start-process! [test node]
  (let [existing (live-pid)]
    (when-not existing
      (c/exec :rm :-f pid-file)
      (when-not (= :started (cu/start-daemon! {:env (server-env test)
                                               :logfile log-file
                                               :pidfile pid-file
                                               :chdir run-dir}
                                              binary))
        (throw (ex-info "kvns launch was not confirmed" {:node node}))))
    (let [pid (wait-for! 5 {:node node} "No live kvns process after launch" live-pid)
          {:keys [ping info] :as status} (probe-status! test node)]
      (when-not (and (= "PONG" ping)
                     (str/includes? info "kvns_version:")
                     (str/includes? info "role:master\r\nconnected_slaves:0\r\n")
                     (= pid (live-pid)))
        (throw (ex-info "kvns did not become a ready standalone primary"
                        {:node node :pid pid :status status})))
      {:pid pid :started? (nil? existing) :server status})))

(defn- kill-process! [test node]
  (let [pid (or (live-pid)
                (throw (ex-info "No live kvns process to kill" {:node node})))]
    (stop-process!)
    (wait-for! 5 {:node node :pid pid} "Data endpoint stayed reachable after SIGKILL"
               #(endpoint-refuses? test))
    {:pid pid :endpoint :connection-refused}))

(defn db []
  (reify db/DB
    (setup! [_ test node]
      (c/exec :test :-x binary)
      (check-address! test node)
      (c/exec :mkdir :-p run-dir log-dir)
      (c/exec :rm :-f (map #(str log-dir "/" %) artifacts))
      (artifact! "configuration.edn"
                 (pr-str {:node node :env (server-env test)
                          :binary-sha256 (first (str/split (c/exec :sha256sum binary) #"\s+"))}))
      (when-not (endpoint-refuses? test)
        (throw (ex-info "Data endpoint is already occupied" {:node node :port port})))
      (let [{:keys [server]} (start-process! test node)]
        (record-status! test "initial.edn" server)
        (when-not (zero? (:dbsize server))
          (throw (ex-info "kvns is not empty at setup" {:node node :server server}))))
      (record-metrics! test "initial.metrics"))

    (teardown! [_ _ _]
      (stop-process!)
      (c/exec :rm :-rf data-dir))

    db/LogFiles
    (log-files [_ test node]
      (when (live-pid)
        (try
          (record-status! test "final.edn" (probe-status! test node))
          (record-metrics! test "final.metrics")
          (catch Exception e
            (log/warn e "Could not capture final node status" node))))
      (when-not (:leave-db-running? test)
        (stop-process!))
      (into {} (map (fn [filename] [(str log-dir "/" filename) filename])) artifacts))))

(defn- on-node [test f]
  (let [node (first (:nodes test))]
    (get (c/on-nodes test [node] f) node)))

(defn crash-nemesis []
  (reify nemesis/Nemesis
    (setup! [this _] this)

    (invoke! [_ test {:keys [f] :as op}]
      (let [node (first (:nodes test))]
        (assoc op :node node :outcome
               (try
                 (case f
                   :kill (assoc (on-node test kill-process!) :status :killed)
                   (:restart :heal) (assoc (on-node test start-process!) :status :ready))
                 (catch Exception e
                   (log/warn e "Nemesis operation failed" f node)
                   {:status :error :error (ex-message e) :details (ex-data e)})))))

    (teardown! [_ test]
      (try
        (on-node test start-process!)
        (catch Exception e
          (log/warn e "Emergency recovery failed"))))))
