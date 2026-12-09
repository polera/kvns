(ns kvns.ha
  (:require [clojure.string :as str]
            [clojure.tools.logging :as log]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.history :as history]
            [jepsen.independent :as independent]
            [jepsen.nemesis :as nemesis]
            [jepsen.util :as util]
            [kvns.workload :as workload]
            [slingshot.slingshot :refer [try+]])
  (:import (io.lettuce.core ClientOptions RedisClient RedisCommandExecutionException
                            RedisCommandTimeoutException RedisURI$Builder SocketOptions)
           (io.lettuce.core.api StatefulRedisConnection)
           (io.lettuce.core.api.sync RedisCommands)
           (io.lettuce.core.cluster SlotHash)
           (io.lettuce.core.protocol ProtocolVersion)
           (java.time Duration)))

(defn- redis-client [timeout-ms]
  (doto (RedisClient/create)
    (.setOptions (-> (ClientOptions/builder)
                     (.protocolVersion ProtocolVersion/RESP2)
                     (.autoReconnect false)
                     (.socketOptions (-> (SocketOptions/builder)
                                         (.connectTimeout (Duration/ofMillis timeout-ms))
                                         (.build)))
                     (.build)))))

(defn- request [^RedisClient redis {:keys [hosts port timeout-ms]} node f]
  (let [sent? (volatile! false)]
    (try
      (with-open [^StatefulRedisConnection conn
                  (.connect redis (-> (RedisURI$Builder/redis (hosts node) (int port))
                                      (.withTimeout (Duration/ofMillis timeout-ms))
                                      (.build)))]
        (vreset! sent? true)
        {:sent? true :reply (f (.sync conn))})
      (catch RedisCommandExecutionException e
        {:sent? @sent? :redis-error (ex-message e)})
      (catch RedisCommandTimeoutException e
        {:sent? @sent? :timeout? true :error (ex-message e)})
      (catch Exception e
        {:sent? @sent? :error (ex-message e)}))))

(defn- slot-owner [{:keys [hosts port]} {:keys [slot voters]} rows]
  (let [owners (for [[start end [host owner-port]] rows
                     :when (and (number? start) (number? end) (<= start slot end)
                                (= port owner-port))
                     node voters :when (= host (hosts node))]
                 node)]
    (when (= 1 (count owners)) (first owners))))

(defn- advertised-master? [nodes address]
  (boolean
    (some (fn [line]
            (let [[_ endpoint flags] (str/split line #"\s+")]
              (and (= address (first (str/split (or endpoint "") #"@")))
                   (some #{"master"} (str/split (or flags "") #",")))))
          (str/split-lines nodes))))

(defn- leader-view [redis {:keys [hosts port] :as config} {:keys [key slot] :as shard} node]
  (request redis config node
           (fn [^RedisCommands commands]
             (when (= slot (.clusterKeyslot commands key))
               (when-let [owner (slot-owner config shard (.clusterSlots commands))]
                 (when (advertised-master? (.clusterNodes commands) (str (hosts owner) ":" port))
                   owner))))))

(defn- agreed-leader [redis config shard observers]
  (let [views (into {} (pmap (fn [node] [node (leader-view redis config shard node)]) observers))
        leaders (set (map :reply (vals views)))]
    (when (and (= 1 (count leaders)) (first leaders))
      (first leaders))))

(defn- wait-for [ms f]
  (let [deadline (+ (System/nanoTime) (* ms 1000000))]
    (loop []
      (or (f) (when (< (System/nanoTime) deadline)
                (Thread/sleep 150)
                (recur))))))

(defn- addresses! [hosts]
  (let [addresses (into {} (for [[node host] hosts]
                            [node (first (str/split (c/exec :getent :ahostsv4 host) #"\s+"))]))]
    (when-not (and (every? #(re-matches #"(?:[0-9]{1,3}\.){3}[0-9]{1,3}" %) (vals addresses))
                   (= (count hosts) (count (set (vals addresses)))))
      (throw (ex-info "Expected distinct IPv4 data addresses" {:addresses addresses})))
    addresses))

(defn- from-node [test node f]
  (get (c/on-nodes test [node] (fn [_ _] (f))) node))

(defn- probe! [address port]
  (try+
    (c/exec :timeout "0.7s" :bash :-c "exec 3<>/dev/tcp/$1/$2" "probe" address port)
    :reachable
    (catch [:type :jepsen.control/nonzero-exit] {:keys [exit]}
      (if (= 124 exit) :timeout :probe-error))))

(defn- links [test {:keys [port raft-port]} {:keys [old peers addresses]}]
  (apply merge
         (vals (c/on-nodes test (cons old peers)
                 (fn [_ from]
                   (into {} (for [to (if (= old from) peers [old])
                                  p [port raft-port]]
                              [[from to p] (probe! (addresses to) p)])))))))

(defn- complete-links? [{:keys [port raft-port]} {:keys [old peers]} probes status]
  (let [expected (set (for [peer peers
                            [from to] [[old peer] [peer old]]
                            p [port raft-port]]
                        [from to p]))]
    (and (= expected (set (keys probes)))
         (every? #{status} (vals probes)))))

(defn- iptables [& args]
  (apply c/exec :iptables :-w 5 args))

(defn- install! [test {:keys [port raft-port]} {:keys [old peers addresses chains]}]
  (let [ports (str port "," raft-port)]
    (from-node test old
      #(doseq [[parent chain direction] chains]
         (iptables :-N chain)
         (doseq [peer peers]
           (iptables :-A chain direction (addresses peer) :-p :tcp
                     :-m :multiport :--ports ports :-j :DROP))
         (iptables :-I parent 1 :-j chain)))))

(defn- cleanup! [test {:keys [old chains]}]
  (from-node test old
    #(doseq [[parent chain] chains]
       (let [jump (str "-A " parent " -j " chain)]
         (while (some #{jump} (str/split-lines (iptables :-S parent)))
           (iptables :-D parent :-j chain))
         (when (some #{(str "-N " chain)} (str/split-lines (iptables :-S)))
           (iptables :-F chain)
           (iptables :-X chain))))))

(defn- partition! [redis test {:keys [hot control hosts] :as config} state]
  (let [leaders (wait-for 12000 #(when-let [old (agreed-leader redis config hot (:voters hot))]
                                 (when-let [control-node (agreed-leader redis config control (:voters control))]
                                   {:old old :control-node control-node})))]
    (if-let [old (:old leaders)]
      (let [prefix (str "KVHA" (subs (workload/token) 0 8))
            cut (assoc leaders
                       :peers (vec (remove #{old} (:voters hot)))
                       :addresses (from-node test old #(addresses! hosts))
                       :chains [["INPUT" (str prefix "I") "-s"]
                                ["OUTPUT" (str prefix "O") "-d"]])
            before (links test config cut)]
        (reset! state cut)
        (if (and (complete-links? config cut before :reachable)
                 (= old (agreed-leader redis config hot (:voters hot))))
          (do
            (install! test config cut)
            (let [after (links test config cut)
                  new (wait-for 12000 #(agreed-leader redis config hot (:peers cut)))
                  runner (request redis config old #(.ping ^RedisCommands %))
                  verified? (and (complete-links? config cut after :timeout)
                                 (some #{new} (:peers cut)) (= "PONG" (:reply runner)))]
              (swap! state assoc :new new :verified? verified?)
              {:status (if verified? :partition-verified :partition-unverified)
               :old old :new new :peers (:peers cut) :control-node (:control-node cut)
               :before before :after after :runner runner}))
          {:status :baseline-unverified :old old :before before}))
      {:status :leaders-unverified})))

(defn- heal! [redis test {:keys [hot control] :as config} state]
  (if-let [{:keys [old] :as cut} @state]
    (do
      (cleanup! test cut)
      (let [after (links test config cut)
            leaders (when (complete-links? config cut after :reachable)
                      (wait-for 12000 #(when-let [hot-node (agreed-leader redis config hot (:voters hot))]
                                        (when-let [control-node (agreed-leader redis config control (:voters control))]
                                          {:hot-node hot-node :control-node control-node}))))]
        (swap! state merge leaders {:healed? (boolean leaders)})
        (merge {:status (if leaders :heal-verified :heal-unverified) :after after :old old} leaders)))
    {:status :no-partition}))

(defrecord RaftPartition [redis config state]
  nemesis/Nemesis
  (setup! [this _] this)
  (invoke! [_ test {:keys [f] :as op}]
    (assoc op :type :info :outcome
           (try
             (case f
               :partition (partition! @redis test config state)
               :heal (heal! @redis test config state))
             (catch Exception e
               (log/warn e "HA nemesis failed" f)
               {:status :fault-error :error (ex-message e)}))))
  (teardown! [_ test]
    (try
      (when-let [cut @state] (cleanup! test cut))
      (finally
        (when (realized? redis)
          (.shutdown ^RedisClient @redis Duration/ZERO (Duration/ofSeconds 1))))))
  nemesis/Reflection
  (fs [_] #{:partition :heal}))

(defn- moved-node [{:keys [hosts port]} {:keys [slot voters]} message]
  (when-let [[_ s host p] (re-matches #"MOVED (\d+) ([^\s:]+):(\d+)" (or message ""))]
    (when (and (= slot (parse-long s)) (= port (parse-long p)))
      (some #(when (= host (hosts %)) %) voters))))

(defn- cluster-down? [result]
  (boolean (re-find #"^CLUSTERDOWN(?:\s|$)" (or (:redis-error result) ""))))

(defn- classify [config shard {:keys [f value] :as op} node result]
  (let [moved (moved-node config shard (:redis-error result))
        reply (:reply result)
        status (cond
                 (and (= :write f) (= "OK" reply)) :ok
                 (and (= :read f) (contains? result :reply)) :ok
                 (or moved (cluster-down? result) (false? (:sent? result))) :fail
                 (= :read f) :fail
                 :else :info)]
    (cond-> (assoc op :type status :node node :attempt result :moved moved)
      (and (= :read f) (= :ok status)) (assoc :value (independent/tuple (key value) reply)))))

(defn- exec-op [redis config node {:keys [f value]}]
  (let [[k v] value]
    (request redis config node
             (fn [^RedisCommands commands]
               (case f
                 :write (.set commands k v)
                 :read (.get commands k))))))

(defn- target [redis {:keys [hot control] :as config} state routes {:keys [phase lane]}]
  (let [{:keys [old new peers control-node hot-node healed?]} state]
    (case phase
      :partition (case lane
                   :isolated old
                   :hot (let [cached (get @routes :hot)]
                          (if (and cached (some #{cached} peers))
                            cached
                            (or (agreed-leader redis config hot peers) new)))
                   :control (or (get @routes :control)
                                (agreed-leader redis config control (:voters control))
                                control-node))
      :recovery (when healed? (case lane :hot hot-node :isolated-audit hot-node :control control-node))
      :warmup (or (get @routes lane)
                  (let [shard (if (= :control lane) control hot)]
                    (agreed-leader redis config shard (:voters shard)))))))

(defn- invoke-routed [redis config state routes {:keys [lane] :as op} shard]
  (if-let [initial (target redis config @state routes op)]
    (loop [node initial hops 0]
      (let [result (exec-op redis config node op)
            classified (classify config shard op node result)
            moved (:moved classified)]
        (cond
          (= :ok (:type classified))
          (do
            (swap! routes assoc lane node)
            classified)

          (and moved (< hops 4)
               (not (and (= :partition (:phase op)) (= moved (:old @state)))))
          (do
            (swap! routes assoc lane moved)
            (recur moved (inc hops)))

          :else
          (do
            (swap! routes dissoc lane)
            classified))))
    (assoc op :type :fail :error :leader-unavailable)))

(defrecord RaftClient [redis config state routes]
  client/Client
  (open! [this _ _] (assoc this :routes (atom {})))
  (setup! [this _] this)
  (invoke! [_ _ {:keys [lane] :as op}]
    (let [shard (if (= :control lane) (:control config) (:hot config))]
      (if (= :isolated lane)
        (if-let [node (:old @state)]
          (classify config shard op node (exec-op @redis config node op))
          (assoc op :type :fail :error :leader-unavailable))
        (invoke-routed @redis config state routes op shard))))
  (teardown! [this _] this)
  (close! [_ _] nil)
  client/Reusable
  (reusable? [_ _] true))

(defn analyze [config history]
  (let [events (vec (map-indexed vector history))
        nemesis-start (fn [f]
                        (some (fn [[i op]]
                                (when (and (= :nemesis (:process op)) (= f (:f op))
                                           (nil? (:outcome op)))
                                  [i op])) events))
        nemesis-done (fn [f status]
                       (some (fn [[i op]]
                               (when (and (= :nemesis (:process op)) (= f (:f op))
                                          (= status (get-in op [:outcome :status])))
                                 [i (:outcome op)])) events))
        [cut-start] (nemesis-start :partition)
        [cut-end {:keys [old new peers]}] (nemesis-done :partition :partition-verified)
        [heal-start] (nemesis-start :heal)
        [heal-end] (nemesis-done :heal :heal-verified)
        hot-voters (set (get-in config [:hot :voters]))
        control-voters (set (get-in config [:control :voters]))
        cut? (and cut-start cut-end (< cut-start cut-end) (hot-voters old)
                  (= (disj hot-voters old) (set peers)) ((disj hot-voters old) new))
        invokes (into {} (for [[i op] events :when (and (= :invoke (:type op)) (integer? (:process op)))]
                           [(:op-id op) [i op]]))
        window (fn [from to]
                 (when (and from to)
                   (keep (fn [[i op]]
                           (when-let [[start call] (invokes (:op-id op))]
                             (when (and (< from start i to) (#{:ok :fail :info} (:type op))
                                        (= (select-keys call [:process :f :lane :phase])
                                           (select-keys op [:process :f :lane :phase])))
                               op))) events)))
        during (when cut? (window cut-end (or heal-start (count events))))
        warmup (window -1 cut-start)
        healed? (and cut? heal-start heal-end (< cut-end heal-start heal-end))
        recovery (when healed? (window heal-end (count events)))
        hot-nodes (if cut? (disj hot-voters old) #{})
        served (fn [ops lane voters]
                 (let [ok (filter #(and (= :ok (:type %)) (= lane (:lane %)) (voters (:node %))) ops)]
                   (every? #(some (fn [op] (= % (:f op))) ok) [:write :read])))
        isolated (filter #(and (= :isolated (:lane %)) (= old (:node %)) (= :write (:f %))) during)
        witness (some #(when (and (= old (:node %)) (= :write (:f %)) (= :ok (:type %))) %) during)
        isolated-probe? (some (fn [{:keys [moved attempt]}]
                                (and (:sent? attempt)
                                     (or (hot-nodes moved) (cluster-down? attempt) (:timeout? attempt)
                                         (re-find #"^TRYAGAIN(?:\s|$)" (or (:redis-error attempt) "")))))
                              isolated)
        coverage {:partition-verified? (boolean cut?)
                  :warmup-hot? (served warmup :hot (if old #{old} #{}))
                  :warmup-control? (served warmup :control control-voters)
                  :isolated-write-probed? (boolean isolated-probe?)
                  :majority-served? (served during :hot (if cut? #{new} #{}))
                  :control-served? (served during :control control-voters)
                  :heal-verified? (boolean healed?)
                  :recovery-hot? (served recovery :hot hot-voters)
                  :recovery-isolated? (boolean (some #(and (= :ok (:type %)) (= :read (:f %))
                                                           (= :isolated-audit (:lane %)) (hot-voters (:node %)))
                                                     recovery))
                  :recovery-control? (served recovery :control control-voters)}]
    {:valid? (cond witness false (every? true? (vals coverage)) true :else :unknown)
     :coverage coverage :isolated-leader old :replacement-leader new :isolated-ack witness
     :partition-outcomes (update-vals (group-by :lane during) #(frequencies (map :type %)))}))

(defn- traffic [config phase lane]
  (let [k (case lane
            :control (get-in config [:control :key])
            (:isolated :isolated-audit) (get-in config [:hot :isolated-key])
            (get-in config [:hot :key]))
        fs (case lane :isolated [:write] :isolated-audit [:read] [:write :read])]
    (gen/map (fn [op]
               (let [id (workload/token)]
                 (assoc op :op-id id :phase phase :lane lane
                        :value (independent/tuple k (when (= :write (:f op)) id)))))
             (cycle (map (fn [f] {:f f}) fs)))))

(defn- scenario [config {:keys [time-limit ha-warmup-seconds ha-recovery-seconds ha-sample-delay]}]
  (let [run (fn [phase seconds lanes]
              (let [lane-count (count lanes)
                    generators (map-indexed
                                 (fn [index lane]
                                   (let [traffic (traffic config phase lane)
                                         traffic (if (= :isolated lane) (gen/limit 3 traffic) traffic)]
                                     (gen/on-threads
                                       #(and (integer? %) (= index (mod % lane-count)))
                                       (gen/delay (or ha-sample-delay 0.25) traffic))))
                                 lanes)]
                (gen/clients (gen/time-limit seconds (apply gen/any generators)))))]
    (gen/phases
      (run :warmup (or ha-warmup-seconds 5) [:hot :control])
      (gen/nemesis {:f :partition})
      (run :partition (or time-limit 20) [:isolated :hot :control])
      (gen/nemesis {:f :heal})
      (run :recovery (or ha-recovery-seconds 5) [:hot :control :isolated-audit]))))

(defn- retire-crashed-processes [h]
  (let [crashed (into {}
                      (map-indexed (fn [index op] [(:op-id op) (dec (- index))])
                                   (filter #(and (= :info (:type %)) (integer? (:process %))
                                                 (some? (:op-id %))) h)))]
    (history/map (fn [op]
                   (if-let [process (get crashed (:op-id op))]
                     (assoc op :process process)
                     op))
                 h)))

(defn- linearizable-checker [limit]
  (let [inner (independent/checker (checker/linearizable {:model (workload/strict-register)}))]
    (reify checker/Checker
      (check [_ test h opts]
        (let [register-ops (retire-crashed-processes
                             (history/filter #(integer? (:process %)) h))]
          (util/timeout (* 1000 limit) {:valid? :unknown :error :checker-timeout}
            (checker/check inner test register-ops opts)))))))

(defn profile [{:keys [nodes concurrency redis-port ha-data-hosts ha-raft-port
                       redis-timeout-ms checker-timeout] :as opts}]
  (let [nodes (vec nodes)
        concurrency (or concurrency 8)
        prefix (str "jepsen/ha/" (workload/token) "/")
        shard (fn [voters tag]
                (let [key (str prefix "{" tag "}")]
                  {:voters voters :key key :isolated-key (str key "/isolated")
                   :slot (SlotHash/getSlot ^String key)}))]
    (when-not (and (= 6 (count nodes) (count (distinct nodes))) (>= concurrency 3))
      (throw (ex-info "Raft HA requires six distinct nodes and at least three client threads"
                      {:nodes nodes :concurrency concurrency})))
    (let [config {:hosts ha-data-hosts :port (or redis-port 6480) :raft-port (or ha-raft-port 7480)
                  :timeout-ms (or redis-timeout-ms 2500)
                  :hot (shard (subvec nodes 0 3) "bar") :control (shard (subvec nodes 3 6) "foo")}
          state (atom nil)
          redis (delay (redis-client (:timeout-ms config)))]
      {:ha-config config
       :concurrency concurrency
       :client (->RaftClient redis config state nil)
       :nemesis (->RaftPartition redis config state)
       :generator (scenario config opts)
       :checker (checker/compose
                  {:linearizable (linearizable-checker (or checker-timeout 120))
                   :ha (reify checker/Checker
                         (check [_ _ h _] (analyze config h)))})})))
