(ns kvns.cluster-core-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.db :as db]
            [kvns.cluster-core :as cluster-core]
            [kvns.cluster-db :as cluster-db])
  (:import (com.fasterxml.jackson.databind ObjectMapper)))

(def nodes ["db1-ssh" "db2-ssh" "db3-ssh" "db4-ssh" "db5-ssh" "db6-ssh"])

(deftest cluster-profiles-use-the-same-topology-as-their-database
  (let [ha (cluster-core/cluster-test {:workload :ha :nodes nodes :concurrency 6})
        migration (cluster-core/cluster-test {:workload :migration :nodes (subvec nodes 0 3)})
        parsed (.readValue (ObjectMapper.) ^String (cluster-db/raft-config-json (:cluster-config ha)) java.util.Map)
        shards (vec (get parsed "shards"))]
    (is (true? (get-in ha [:cluster-config :ha?])))
    (is (= 7480 (get-in ha [:cluster-config :raft-port])))
    (is (<= 32 (count (get-in ha [:cluster-config :raft-token]))))
    (is (= (get-in ha [:cluster-config :hosts]) (get-in ha [:ha-config :hosts])))
    (is (= {"db1-ssh" "1" "db2-ssh" "2" "db3-ssh" "3"
            "db4-ssh" "4" "db5-ssh" "5" "db6-ssh" "6"}
           (get-in ha [:cluster-config :ids])))
    (is (= "jepsen" (get parsed "cluster_id")))
    (is (= [[0 8191] [8192 16383]]
           (mapv (fn [s] [(get s "start") (get s "end")]) shards)))
    (is (= [["1" "2" "3"] ["4" "5" "6"]]
           (mapv #(vec (keys (get % "voters"))) shards)))
    (is (= {"resp" "db1-data:6480" "rpc" "http://db1-data:7480"}
           (get-in (first shards) ["voters" "1"])))
    (is (= {"resp" "db6-data:6480" "rpc" "http://db6-data:7480"}
           (get-in (second shards) ["voters" "6"])))
    (is (= 0 (get-in migration [:cluster-config :replicas])))
    (is (nil? (get-in migration [:cluster-config :ha?])))
    (is (= ["db1-data" 6480] (get-in migration [:client :initial-routes 2663])))
    (is (= [(first nodes)] (db/primaries (:db ha) ha)))
    (is (satisfies? db/Primary (:db ha)))
    (is (satisfies? db/LogFiles (:db migration)))))

(deftest raft-server-environment-uses-static-layout-and-persistent-node-directories
  (let [{:keys [cluster-config]} (cluster-core/cluster-test {:workload :ha :nodes nodes :concurrency 6})
        env ((var kvns.cluster-db/server-env) cluster-config "db3-ssh" "10.89.3.4")]
    (is (= "true" (:KVNS_CLUSTER_ENABLED env)))
    (is (= "/run/kvns-jepsen-cluster/raft-cluster.json" (:KVNS_RAFT_CONFIG env)))
    (is (= "3" (:KVNS_RAFT_NODE_ID env)))
    (is (= "db3-data:7480" (:KVNS_RAFT_LISTEN env)))
    (is (= (:raft-token cluster-config) (:KVNS_RAFT_TOKEN env)))
    (is (= "/data/kvns/jepsen-raft/3" (:KVNS_DATA_DIR env)))
    (is (= "" (:KVNS_PERSIST_PATH env)))))

(deftest invalid-cluster-configurations-are-rejected
  (testing "ordered nodes and advertised addresses must be distinct"
    (is (thrown? clojure.lang.ExceptionInfo
                 (cluster-core/cluster-test {:workload :ha :nodes (assoc nodes 5 "db1-ssh")})))
    (is (thrown? clojure.lang.ExceptionInfo
                 (cluster-core/cluster-test {:workload :migration :nodes (subvec nodes 0 3)
                                             :migration-hosts {"db2-ssh" "db1-data"}}))))
  (testing "custom routing cannot disagree with the actual topology"
    (is (thrown? clojure.lang.ExceptionInfo
                 (cluster-core/cluster-test {:workload :migration :nodes (subvec nodes 0 3)
                                             :migration-endpoints {"db1-ssh" ["other" 6480]}}))))
  (testing "raft port and token must be valid"
    (is (thrown? clojure.lang.ExceptionInfo
                 (cluster-core/cluster-test {:workload :ha :nodes nodes :ha-raft-port 6480})))
    (is (thrown? clojure.lang.ExceptionInfo
                 (cluster-core/cluster-test {:workload :ha :nodes nodes :ha-raft-token "too-short"})))
    (is (thrown? clojure.lang.ExceptionInfo
                 (cluster-core/cluster-test {:workload :ha :nodes nodes
                                             :ha-raft-token "contains spaces and is over 32 characters long"})))))
