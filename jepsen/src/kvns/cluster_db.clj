(ns kvns.cluster-db
  (:require [clojure.string :as str]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [jepsen.db :as db]
            [slingshot.slingshot :refer [try+]])
  (:import (com.fasterxml.jackson.databind ObjectMapper)))

(def port 6480)
(def raft-port 7480)
(def default-raft-token "kvns-jepsen-raft-token-0123456789abcdef")
(def ^:private binary "/usr/local/bin/kvns")
(def ^:private data-dir "/data/kvns/jepsen-cluster")
(def ^:private raft-data-dir "/data/kvns/jepsen-raft")
(def ^:private raft-config-path "/run/kvns-jepsen-cluster/raft-cluster.json")
(def ^:private run-dir "/run/kvns-jepsen-cluster")
(def ^:private log-dir "/var/log/kvns-jepsen-cluster")
(def ^:private server-pid (str run-dir "/server.pid"))
(def ^:private server-log (str log-dir "/server.log"))
(def ^:private init-log (str log-dir "/init.log"))

(defn- wait-for! [seconds description details f]
  (let [deadline (+ (System/nanoTime) (* seconds 1000000000))]
    (loop []
      (if-let [result (f)]
        result
        (if (< (System/nanoTime) deadline)
          (do (Thread/sleep 100) (recur))
          (throw (ex-info description details)))))))

(defn- live-pid [path]
  (when (cu/file? path)
    (let [pid (parse-long (str/trim (c/exec :cat path)))]
      (when-not (and pid (> pid 1))
        (throw (ex-info "Invalid daemon PID file" {:path path})))
      (try+
        (when (= binary (c/exec :readlink (str "/proc/" pid "/exe"))) pid)
        (catch [:type :jepsen.control/nonzero-exit :exit 1] _ nil)))))

(defn- stop! [path]
  (when-let [pid (live-pid path)]
    (c/exec :start-stop-daemon :--stop :--signal :KILL :--pidfile path :--exec binary)
    (wait-for! 5 "Daemon did not stop" {:pid pid :pidfile path} #(not (live-pid path))))
  (c/exec :rm :-f path))

(defn- start! [path logfile env & args]
  (when (live-pid path)
    (throw (ex-info "Daemon is already running" {:pidfile path})))
  (c/exec :rm :-f path)
  (when-not (= :started (apply cu/start-daemon!
                              {:env env :logfile logfile :pidfile path :chdir run-dir}
                              binary args))
    (throw (ex-info "Daemon did not start" {:pidfile path})))
  (wait-for! 5 "Daemon exited during startup" {:pidfile path} #(live-pid path)))

(defn- address! [host node]
  (let [address (first (str/split (str/trim (c/exec :getent :ahostsv4 host)) #"\s+"))
        local (set (str/split (str/trim (c/exec :hostname :-I)) #"\s+"))]
    (when-not (and (re-matches #"(?:[0-9]{1,3}\.){3}[0-9]{1,3}" address)
                   (contains? local address))
      (throw (ex-info "Data host must resolve to the node's IPv4 interface"
                      {:node node :host host :address address :local local})))
    address))

(defn- ping? [host port]
  (try+
    (= "PONG" (str/trim (c/exec :timeout "1s" :redis-cli :--raw :-h host :-p port :PING)))
    (catch [:type :jepsen.control/nonzero-exit] _ false)))

(def ^:private mapper (ObjectMapper.))

(defn raft-config-json [{:keys [nodes hosts ids port raft-port]}]
  (let [shard (fn [start end members]
                {"start" start
                 "end" end
                 "voters" (into (sorted-map)
                                (map (fn [node]
                                       [(ids node) {"resp" (str (hosts node) ":" port)
                                                    "rpc" (str "http://" (hosts node) ":" raft-port)}])
                                     members))})]
    (.writeValueAsString mapper
      {"cluster_id" "jepsen"
       "shards" [(shard 0 8191 (subvec (vec nodes) 0 3))
                 (shard 8192 16383 (subvec (vec nodes) 3 6))]})))

(defn- server-env [{:keys [hosts ids port raft-port raft-token ha?]} node address]
  (cond-> {:KVNS_HOST address
           :KVNS_PORT (str port)
           :KVNS_METRICS_HOST address
           :KVNS_METRICS_PORT "9090"
           :KVNS_CLUSTER_ENABLED "true"
           :KVNS_CLUSTER_NODE_ID (ids node)
           :KVNS_CLUSTER_ANNOUNCE_IP (hosts node)
           :KVNS_CLUSTER_ANNOUNCE_PORT (str port)
           :KVNS_REPLICAOF ""
           :KVNS_REQUIREPASS ""
           :KVNS_REPLICA_AUTH ""
           :KVNS_EVICTION_POLICY "none"
           :KVNS_MEMORY_LIMIT "128mb"
           :KVNS_PERSIST_PATH ""
           :KVNS_DATA_DIR (if ha? (str raft-data-dir "/" (ids node)) "off")
           :KVNS_MIGRATION_BATCH_KEYS "1"
           :KVNS_MIGRATION_RATE_LIMIT_BYTES "16384"
           :RUST_LOG "info"}
    ha? (assoc :KVNS_RAFT_CONFIG raft-config-path
               :KVNS_RAFT_NODE_ID (ids node)
               :KVNS_RAFT_LISTEN (str (hosts node) ":" raft-port)
               :KVNS_RAFT_TOKEN (or raft-token default-raft-token))))

(defn- write-artifact! [filename value]
  (c/exec :printf "%s" value :> (str log-dir "/" filename)))

(defn- capture-topology! [{:keys [hosts port]} node filename]
  (write-artifact! filename (c/exec :timeout "3s" :redis-cli :--raw :-h (hosts node) :-p port :CLUSTER :NODES)))

(defn- start-server! [{:keys [hosts ids port ha?] :as config} node]
  (let [address (address! (hosts node) node)
        env (server-env config node address)]
    (c/exec :test :-x binary)
    (c/exec :mkdir :-p run-dir log-dir)
    (when ha?
      (c/exec :mkdir :-p (str raft-data-dir "/" (ids node)))
      (c/exec :printf "%s" (raft-config-json config) :> raft-config-path))
    (c/exec :rm :-f server-log init-log
            (str log-dir "/configuration.edn") (str log-dir "/initial-topology.txt")
            (str log-dir "/final-topology.txt"))
    (write-artifact! "configuration.edn" (pr-str {:node node :env env :cluster config}))
    (when (ping? address port)
      (throw (ex-info "Data endpoint is already occupied" {:node node :address address :port port})))
    (start! server-pid server-log env)
    (wait-for! 20 "Server did not answer PING" {:node node :host (hosts node) :port port}
               #(and (live-pid server-pid) (ping? (hosts node) port)))))

(defn db [config]
  (reify db/DB
    (setup! [_ _ node]
      (start-server! config node))

    (teardown! [_ _ _]
      (stop! server-pid)
      (when-not (:ha? config)
        (c/exec :rm :-rf data-dir raft-data-dir)))

    db/Primary
    (primaries [_ _] [(first (:nodes config))])
    (setup-primary! [_ test _]
      (let [{:keys [nodes hosts ids port ha?]} config]
        (if ha?
          (do
            (write-artifact! "init.log" "static-raft")
            (c/on-nodes test nodes (fn [_ node] (capture-topology! config node "initial-topology.txt"))))
          (let [spec (str/join "," (map #(str (ids %) ":" (hosts %) ":" port) nodes))
                output (c/exec binary :--cluster-init :--nodes spec :--replicas-per-shard "0")]
            (write-artifact! "init.log" output)
            (when-not (str/includes? output "cluster initialized across")
              (throw (ex-info "Cluster was not freshly initialized" {:output output :nodes nodes})))
            (c/on-nodes test nodes (fn [_ node] (capture-topology! config node "initial-topology.txt")))))))

    db/LogFiles
    (log-files [_ _ node]
      (when (live-pid server-pid)
        (try
          (capture-topology! config node "final-topology.txt")
          (catch Exception _ nil)))
      (cond-> {server-log "server.log"
               init-log "init.log"
               (str log-dir "/configuration.edn") "configuration.edn"
               (str log-dir "/initial-topology.txt") "initial-topology.txt"
               (str log-dir "/final-topology.txt") "final-topology.txt"}
        (:ha? config) (assoc raft-config-path "raft-cluster.json")))))
