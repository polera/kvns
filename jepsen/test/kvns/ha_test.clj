(ns kvns.ha-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator.test :as gt]
            [jepsen.history :as history]
            [jepsen.independent :as independent]
            [jepsen.nemesis :as nemesis]
            [kvns.ha :as ha]))

(def config
  {:hosts {"n1" "n1-data" "n2" "n2-data" "n3" "n3-data"
           "n4" "n4-data" "n5" "n5-data" "n6" "n6-data"}
   :port 6480
   :raft-port 7480
   :timeout-ms 1000
   :hot {:voters ["n1" "n2" "n3"]
         :key "jepsen/ha/test/{bar}"
         :isolated-key "jepsen/ha/test/{bar}/isolated"
         :slot 5061}
   :control {:voters ["n4" "n5" "n6"]
             :key "jepsen/ha/test/{foo}"
             :isolated-key "jepsen/ha/test/{foo}/isolated"
             :slot 12182}})

(defn- client-pair [process phase lane f id k v node type extra]
  [{:process process :type :invoke :f f :op-id id :phase phase :lane lane
    :value (independent/tuple k (when (= :write f) v))}
   (merge {:process process :type type :f f :op-id id :phase phase :lane lane
           :node node :value (independent/tuple k v)}
          extra)])

(defn- nemesis-pair [f outcome]
  [{:process :nemesis :type :info :f f}
   {:process :nemesis :type :info :f f :outcome outcome}])

(defn- full-history
  [{:keys [cut-status heal-status isolated-type isolated-attempt majority-ops control-ops recovery-ops]
    :or {cut-status :partition-verified
         heal-status :heal-verified
         isolated-type :info
         isolated-attempt {:sent? true :redis-error "TRYAGAIN cluster write timed out"}
         majority-ops :default
         control-ops :default
         recovery-ops :default}}]
  (let [hot-k (get-in config [:hot :key])
        iso-k (get-in config [:hot :isolated-key])
        ctl-k (get-in config [:control :key])
        maj (if (= :default majority-ops)
              (concat (client-pair 0 :partition :hot :write "p-hw" hot-k "v2" "n3" :ok {:attempt {:sent? true :reply "OK"}})
                      (client-pair 0 :partition :hot :read "p-hr" hot-k "v2" "n3" :ok {:attempt {:sent? true :reply "v2"}}))
              majority-ops)
        ctl (if (= :default control-ops)
              (concat (client-pair 1 :partition :control :write "p-cw" ctl-k "c2" "n5" :ok {:attempt {:sent? true :reply "OK"}})
                      (client-pair 1 :partition :control :read "p-cr" ctl-k "c2" "n5" :ok {:attempt {:sent? true :reply "c2"}}))
              control-ops)
        rec (if (= :default recovery-ops)
              (concat (client-pair 0 :recovery :hot :write "r-hw" hot-k "v3" "n3" :ok {:attempt {:sent? true :reply "OK"}})
                      (client-pair 0 :recovery :hot :read "r-hr" hot-k "v3" "n3" :ok {:attempt {:sent? true :reply "v3"}})
                      (client-pair 1 :recovery :control :write "r-cw" ctl-k "c3" "n5" :ok {:attempt {:sent? true :reply "OK"}})
                      (client-pair 1 :recovery :control :read "r-cr" ctl-k "c3" "n5" :ok {:attempt {:sent? true :reply "c3"}})
                      (client-pair 2 :recovery :isolated-audit :read "r-ir" iso-k nil "n3" :ok {:attempt {:sent? true :reply nil}}))
              recovery-ops)]
    (vec (concat
           (client-pair 0 :warmup :hot :write "w-hw" hot-k "v1" "n2" :ok {:attempt {:sent? true :reply "OK"}})
           (client-pair 0 :warmup :hot :read "w-hr" hot-k "v1" "n2" :ok {:attempt {:sent? true :reply "v1"}})
           (client-pair 1 :warmup :control :write "w-cw" ctl-k "c1" "n5" :ok {:attempt {:sent? true :reply "OK"}})
           (client-pair 1 :warmup :control :read "w-cr" ctl-k "c1" "n5" :ok {:attempt {:sent? true :reply "c1"}})
           (when cut-status
             (nemesis-pair :partition {:status cut-status :old "n2" :new "n3" :peers ["n1" "n3"]}))
           (when isolated-type
             (client-pair 2 :partition :isolated :write "p-iso" iso-k "stale" "n2" isolated-type
                          {:attempt isolated-attempt}))
           maj
           ctl
           (when heal-status
             (nemesis-pair :heal {:status heal-status :old "n2" :hot-node "n3" :control-node "n5"}))
           rec))))

(deftest dynamic-leader-partition-and-heal-passes-when-fully-covered
  (let [result (ha/analyze config (full-history {}))]
    (is (true? (:valid? result)))
    (is (= "n2" (:isolated-leader result)))
    (is (= "n3" (:replacement-leader result)))
    (is (nil? (:isolated-ack result)))
    (is (every? true? (vals (:coverage result))))))

(deftest isolated-old-primary-ack-is-a-safety-counterexample
  (testing "direct write acknowledged by isolated old leader fails"
    (let [result (ha/analyze config (full-history {:isolated-type :ok
                                                   :isolated-attempt {:sent? true :reply "OK"}}))]
      (is (false? (:valid? result)))
      (is (= "n2" (get-in result [:isolated-ack :node])))))
  (testing "counterexample dominates missing coverage"
    (let [result (ha/analyze config (full-history {:isolated-type :ok
                                                   :isolated-attempt {:sent? true :reply "OK"}
                                                   :majority-ops []
                                                   :heal-status nil
                                                   :recovery-ops []}))]
      (is (false? (:valid? result))))))

(deftest missing-coverage-is-unknown
  (testing "unverified partition"
    (let [result (ha/analyze config (full-history {:cut-status :partition-unverified}))]
      (is (= :unknown (:valid? result)))
      (is (false? (get-in result [:coverage :partition-verified?])))))
  (testing "no isolated write probe"
    (let [result (ha/analyze config (full-history {:isolated-type nil}))]
      (is (= :unknown (:valid? result)))
      (is (false? (get-in result [:coverage :isolated-write-probed?])))))
  (testing "new leader majority did not serve"
    (let [result (ha/analyze config (full-history {:majority-ops []}))]
      (is (= :unknown (:valid? result)))
      (is (false? (get-in result [:coverage :majority-served?])))))
  (testing "control shard unavailable during partition"
    (let [result (ha/analyze config (full-history {:control-ops []}))]
      (is (= :unknown (:valid? result)))
      (is (false? (get-in result [:coverage :control-served?])))))
  (testing "unverified heal"
    (let [result (ha/analyze config (full-history {:heal-status :heal-unverified}))]
      (is (= :unknown (:valid? result)))
      (is (false? (get-in result [:coverage :heal-verified?])))))
  (testing "no post-heal traffic"
    (let [result (ha/analyze config (full-history {:recovery-ops []}))]
      (is (= :unknown (:valid? result)))
      (is (false? (get-in result [:coverage :recovery-hot?])))))
  (testing "no audit of the isolated write key after healing"
    (let [events (remove #(= :isolated-audit (:lane %)) (full-history {}))
          result (ha/analyze config events)]
      (is (= :unknown (:valid? result)))
      (is (false? (get-in result [:coverage :recovery-isolated?]))))))

(deftest isolated-write-coverage-accepts-only-unacknowledged-sent-probes
  (doseq [[type attempt] [[:info {:sent? true :redis-error "TRYAGAIN outcome unknown"}]
                          [:info {:sent? true :timeout? true :error "timed out"}]
                          [:fail {:sent? true :redis-error "CLUSTERDOWN Raft leader unavailable"}]
                          [:fail {:sent? true :redis-error "MOVED 5061 n3-data:6480"}]]]
    (let [events (full-history {:isolated-type type :isolated-attempt attempt})
          events (if (= "MOVED 5061 n3-data:6480" (:redis-error attempt))
                   (mapv #(if (and (= "p-iso" (:op-id %)) (not= :invoke (:type %)))
                            (assoc % :moved "n3") %) events)
                   events)
          result (ha/analyze config events)]
      (is (true? (:valid? result)))
      (is (true? (get-in result [:coverage :isolated-write-probed?])))))
  (let [result (ha/analyze config (full-history
                                    {:isolated-type :fail
                                     :isolated-attempt {:sent? false :error "connection refused"}}))]
    (is (= :unknown (:valid? result)))
    (is (false? (get-in result [:coverage :isolated-write-probed?])))))

(deftest command-classification-handles-moved-tryagain-and-timeouts
  (let [classify (var kvns.ha/classify)
        hot (:hot config)
        w-op {:f :write :value (independent/tuple (:key hot) "v1")}
        r-op {:f :read :value (independent/tuple (:key hot) nil)}]
    (is (= :ok (:type (classify config hot w-op "n2" {:sent? true :reply "OK"}))))
    (let [moved (classify config hot w-op "n1" {:sent? true :redis-error "MOVED 5061 n3-data:6480"})]
      (is (= :fail (:type moved)))
      (is (= "n3" (:moved moved))))
    (is (= :info (:type (classify config hot w-op "n2" {:sent? true :redis-error "TRYAGAIN timeout"}))))
    (is (= :fail (:type (classify config hot w-op "n2" {:sent? true :redis-error "CLUSTERDOWN Raft leader unavailable"}))))
    (is (= :info (:type (classify config hot w-op "n2" {:sent? true :timeout? true :error "timed out"}))))
    (is (= :fail (:type (classify config hot w-op "n2" {:sent? false :error "refused"}))))
    (is (= :fail (:type (classify config hot r-op "n2" {:sent? true :redis-error "TRYAGAIN timeout"}))))
    (let [read-ok (classify config hot r-op "n3" {:sent? true :reply "v1"})]
      (is (= :ok (:type read-ok)))
      (is (= (independent/tuple (:key hot) "v1") (:value read-ok))))
    (let [advertised-master? (var kvns.ha/advertised-master?)
          nodes (str "1 n1-data:6480@0 slave 2 0 0 0 connected\n"
                     "2 n2-data:6480@0 myself,master - 0 0 0 connected 0-8191\n")]
      (is (true? (advertised-master? nodes "n2-data:6480")))
      (is (false? (advertised-master? nodes "n1-data:6480"))))))

(deftest profile-wires-two-shards-generator-and-linearizability-checker
  (let [{:keys [ha-config] :as overlay}
        (ha/profile {:nodes ["n1-ssh" "n2-ssh" "n3-ssh" "n4-ssh" "n5-ssh" "n6-ssh"]
                     :ha-data-hosts {"n1-ssh" "n1-data" "n2-ssh" "n2-data" "n3-ssh" "n3-data"
                                     "n4-ssh" "n4-data" "n5-ssh" "n5-data" "n6-ssh" "n6-data"}
                     :concurrency 6 :redis-port 6480 :ha-raft-port 7480
                     :time-limit 5 :ha-warmup-seconds 2 :ha-recovery-seconds 2})]
    (is (<= 0 (get-in ha-config [:hot :slot]) 8191))
    (is (<= 8192 (get-in ha-config [:control :slot]) 16383))
    (is (satisfies? client/Client (:client overlay)))
    (is (satisfies? nemesis/Nemesis (:nemesis overlay)))
    (is (= #{:partition :heal} (nemesis/fs (:nemesis overlay))))
    (let [invocations (gt/perfect (gt/n+nemesis-context 6) (:generator overlay))
          nemesis-ops (map :f (filter #(= :nemesis (:process %)) invocations))
          partition-ops (filter #(= :partition (:phase %)) invocations)]
      (is (= [:partition :heal] nemesis-ops))
      (is (= #{:isolated :hot :control} (set (map :lane partition-ops))))
      (is (<= (count (filter #(= :isolated (:lane %)) partition-ops)) 3))
      (doseq [[phase lanes] {:warmup [:hot :control]
                             :partition [:isolated :hot :control]
                             :recovery [:hot :control :isolated-audit]}
              lane lanes
              :let [ops (filter #(and (= phase (:phase %)) (= lane (:lane %))) invocations)]]
        (is (seq ops) (str phase " " lane " received no operations"))
        (is (= (case lane :isolated #{:write} :isolated-audit #{:read} #{:write :read})
               (set (map :f ops))))))
    (let [events (full-history {})
          h (history/history events)
          test {:name "kvns-ha" :start-time 0}
          res (checker/check (:checker overlay) test h {})
          stale (mapv #(if (and (= "p-hr" (:op-id %)) (= :ok (:type %)))
                         (assoc % :value (independent/tuple (get-in config [:hot :key]) "v1"))
                         %) events)
          bad (checker/check (:checker overlay) test (history/history stale) {})
          impossible-isolated (mapv #(if (and (= "r-ir" (:op-id %)) (= :ok (:type %)))
                                       (assoc % :value (independent/tuple (get-in config [:hot :isolated-key])
                                                                          "unexpected"))
                                       %) events)
          bad-isolated (checker/check (:checker overlay) test (history/history impossible-isolated) {})]
      (is (true? (get-in res [:linearizable :valid?])))
      (is (false? (get-in bad [:linearizable :valid?])))
      (is (false? (:valid? bad)))
      (is (false? (get-in bad-isolated [:linearizable :valid?])))
      (is (false? (:valid? bad-isolated))))))
