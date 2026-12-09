(ns kvns.cluster-core
  (:require [clojure.string :as str]
            [jepsen.control.sshj :as sshj]
            [jepsen.tests :as tests]
            [kvns.cluster-db :as cluster-db]
            [kvns.ha :as ha]
            [kvns.migration :as migration]))

(defn- default-host [node]
  (str (str/replace (name node) #"-ssh$" "") "-data"))

(defn- default-id [node]
  (str/replace (name node) #"-ssh$" ""))

(defn cluster-test [{:keys [nodes workload profile redis-port port] :as options}]
  (let [kind (or profile workload)
        nodes (vec nodes)
        ha? (= :ha kind)
        expected (case kind :ha 6 :migration 3
                       (throw (ex-info "Unknown cluster profile" {:profile kind})))
        port (or redis-port port cluster-db/port)
        raft-port (or (:ha-raft-port options) cluster-db/raft-port)
        hosts (merge (zipmap nodes (map default-host nodes))
                     (if ha? (:ha-data-hosts options) (:migration-hosts options)))
        ids (zipmap nodes (if ha? (map str (range 1 7)) (map default-id nodes)))
        raft-token (when ha? (or (:ha-raft-token options) cluster-db/default-raft-token))
        config (if ha?
                 {:nodes nodes :hosts hosts :ids ids :port port
                  :ha? true :raft-port raft-port :raft-token raft-token}
                 {:nodes nodes :hosts hosts :ids ids :port port :replicas 0})
        endpoints (into {} (map (fn [node] [node [(hosts node) port]]) nodes))]
    (when-not (and (= expected (count nodes)) (= expected (count (distinct nodes)))
                   (every? #(and (string? %) (not (str/blank? %))) nodes)
                   (= (set nodes) (set (keys hosts)) (set (keys ids)))
                   (every? #(and (string? %) (re-matches #"[^\s,:]+" %)) (vals hosts))
                   (every? #(and (string? %) (re-matches #"[^\s,:]+" %)) (vals ids))
                   (= expected (count (set (vals hosts))))
                   (= expected (count (set (vals ids))))
                   (integer? port) (<= 1 port 65535)
                   (or (not ha?)
                       (and (integer? raft-port) (<= 1 raft-port 65535) (not= port raft-port)
                            (string? raft-token) (boolean (re-matches #"[\x21-\x7e]{32,}" raft-token))))
                   (or ha? (nil? (:migration-endpoints options))
                       (= endpoints (:migration-endpoints options))))
      (throw (ex-info "Invalid cluster configuration" {:config config})))
    (let [options (assoc options :nodes nodes :redis-port port :port port
                         :ha-data-hosts hosts :ha-raft-port raft-port
                         :migration-hosts hosts)
          workload (if ha? (ha/profile options) (migration/profile options))]
      (merge tests/noop-test options workload
             {:name (str "kvns-" (name kind))
              :remote (sshj/remote)
              :cluster-config config
              :db (cluster-db/db config)}))))
