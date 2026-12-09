(ns kvns.migration
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.history :as history]
            [jepsen.independent :as independent]
            [jepsen.nemesis :as nemesis]
            [kvns.workload :as workload])
  (:import (io.lettuce.core ClientOptions ClientOptions$DisconnectedBehavior RedisClient
                            RedisCommandExecutionException RedisURI$Builder SocketOptions)
           (io.lettuce.core.api StatefulRedisConnection)
           (io.lettuce.core.api.sync RedisCommands)
           (io.lettuce.core.cluster SlotHash)
           (io.lettuce.core.codec StringCodec)
           (io.lettuce.core.output IntegerOutput StatusOutput)
           (io.lettuce.core.protocol CommandArgs ProtocolKeyword ProtocolVersion)
           (java.nio.charset StandardCharsets)
           (java.time Duration)))

(def ^:private default-nodes ["n1" "n2" "n3"])
(def ^:private hot-keys ["{migration1}:hot-0" "{migration1}:hot-1"])
(def ^:private control-key "{control}:hot")
(def ^:private hot-slot (SlotHash/getSlot ^String (first hot-keys)))
(def ^:private control-slot (SlotHash/getSlot ^String control-key))

(defn- redis-client [timeout-ms]
  (doto (RedisClient/create)
    (.setOptions (-> (ClientOptions/builder)
                     (.autoReconnect false)
                     (.disconnectedBehavior ClientOptions$DisconnectedBehavior/REJECT_COMMANDS)
                     (.protocolVersion ProtocolVersion/RESP2)
                     (.socketOptions (-> (SocketOptions/builder)
                                         (.connectTimeout (Duration/ofMillis timeout-ms))
                                         (.build)))
                     (.build)))))

(defn- connect! [^RedisClient redis [host port] timeout-ms]
  (.connect redis StringCodec/UTF8
            (-> (RedisURI$Builder/redis host (int port))
                (.withTimeout (Duration/ofMillis timeout-ms))
                (.build))))

(def ^:private clusterx
  (let [command (.getBytes "CLUSTERX" StandardCharsets/US_ASCII)]
    (reify ProtocolKeyword
      (getBytes [_] command)
      (toString [_] "CLUSTERX"))))

(defn- clusterx! [^RedisCommands commands output & args]
  (let [arguments (CommandArgs. StringCodec/UTF8)]
    (doseq [arg args] (.add arguments ^String (str arg)))
    (.dispatch commands clusterx output arguments)))

(defn- epoch [commands]
  (clusterx! commands (IntegerOutput. StringCodec/UTF8) "VERSION"))

(defn- error-data [^Exception e]
  {:class (.getName (class e)) :message (.getMessage e)})

(defn- redirect [message]
  (when-let [[_ kind slot host port] (re-matches #"(MOVED|ASK) ([0-9]+) ([^\s:]+):([0-9]+)"
                                               (or message ""))]
    {:kind (if (= "MOVED" kind) :moved :ask)
     :slot (parse-long slot)
     :endpoint [host (parse-long port)]}))

(defn- pinned-attempt! [redis timeout-ms op endpoint ask?]
  (let [[k v] (:value op)
        phase (volatile! :connect)
        asking (volatile! nil)
        start (System/nanoTime)
        result (try
                 (with-open [^StatefulRedisConnection connection (connect! redis endpoint timeout-ms)]
                   (let [^RedisCommands commands (.sync connection)]
                     (when ask?
                       (vreset! phase :asking)
                       (when-not (= "OK" (vreset! asking (.asking commands)))
                         (throw (ex-info "ASKING was not acknowledged" {:reply @asking}))))
                     (vreset! phase :command)
                     {:reply (case (:f op)
                               :read (.get commands k)
                               :write (.set commands k v))}))
                 (catch RedisCommandExecutionException e
                   (let [message (.getMessage e)]
                     (cond-> {:error (error-data e)}
                       (and (= :command @phase) (re-find #"^(MOVED|ASK)(?:\s|$)" (or message "")))
                       (assoc :redirect (or (redirect message) :malformed)))))
                 (catch Exception e
                   {:error (error-data e)}))]
    (cond-> (assoc result :phase @phase :endpoint endpoint :elapsed-ns (- (System/nanoTime) start))
      ask? (assoc :asking @asking))))

(defn- route! [attempt! endpoints routes max-redirects op]
  (loop [endpoint (or (:start-endpoint op) (get @routes (:slot op)))
         ask? false
         attempts []]
    (let [{:keys [reply error redirect phase] :as attempt} (attempt! op endpoint ask?)
          attempts (conj attempts attempt)
          result (assoc op :endpoint endpoint :attempts attempts)]
      (cond
        redirect
        (cond
          (not (and (= (:slot op) (:slot redirect)) (contains? endpoints (:endpoint redirect))))
          (assoc result :type :fail :error :invalid-redirect)

          (> (count attempts) max-redirects)
          (assoc result :type :fail :error :redirect-limit)

          :else
          (do
            (when (= :moved (:kind redirect))
              (swap! routes assoc (:slot op) (:endpoint redirect)))
            (recur (:endpoint redirect) (= :ask (:kind redirect)) attempts)))

        error
        (assoc result :type (if (and (= :write (:f op)) (= :command phase)) :info :fail)
                      :error error)

        (= :read (:f op))
        (assoc result :type :ok :value (independent/tuple (key (:value op)) reply))

        (= "OK" reply)
        (assoc result :type :ok)

        :else
        (assoc result :type :info :error :unexpected-set-reply)))))

(defrecord RoutedClient [redis endpoints initial-routes routes timeout-ms max-redirects]
  client/Client
  (open! [this _ _] (assoc this :routes (atom initial-routes)))
  (setup! [this _] this)
  (invoke! [_ _ op]
    (route! (partial pinned-attempt! @redis timeout-ms) endpoints routes max-redirects op))
  (teardown! [this _] this)
  (close! [_ _] nil)
  client/Reusable
  (reusable? [_ _] true))

(defn- slot-owners [^RedisCommands commands slot]
  (->> (.clusterSlots commands)
       (keep (fn [[start end [host port id]]]
               (when (<= start slot end)
                 {:id id :endpoint [host port]})))
       vec))

(defn- topology [redis endpoints timeout-ms]
  (into (sorted-map)
        (for [[node endpoint] endpoints]
          (with-open [^StatefulRedisConnection connection (connect! redis endpoint timeout-ms)]
            (let [^RedisCommands commands (.sync connection)]
              [node {:id (.clusterMyId commands)
                     :role (first (.role commands))
                     :epoch (epoch commands)
                     :hot (slot-owners commands hot-slot)
                     :control (slot-owners commands control-slot)}])))))

(defn- owner [topology endpoints node]
  {:id (get-in topology [node :id]) :endpoint (get endpoints node)})

(defn- expected-views? [views observers expected-hot expected-control epoch]
  (every? (fn [node]
            (let [view (get views node)]
              (and (= "master" (:role view))
                   (= [expected-hot] (:hot view))
                   (= [expected-control] (:control view))
                   (= epoch (:epoch view)))))
          observers))

(defn- expect! [condition message details]
  (when-not condition (throw (ex-info message details))))

(defn- seed-ledger [{:keys [seed-count seed-bytes]}]
  (let [payload (str/join (repeat seed-bytes "x"))]
    (into (sorted-map)
          (for [i (range seed-count)]
            [(str "{migration1}:seed-" i) (str i ":" payload)]))))

(defn- seed! [redis {:keys [nodes source target observer endpoints timeout-ms] :as config}]
  (let [ledger (seed-ledger config)
        views (topology redis endpoints timeout-ms)
        initial {:source (owner views endpoints source)
                 :target (owner views endpoints target)
                 :observer (owner views endpoints observer)
                 :epoch (get-in views [source :epoch])}]
    (expect! (and (every? string? (map :id (vals views)))
                  (= 3 (count (set (map :id (vals views)))))
                  (expected-views? views nodes (:source initial) (:observer initial) (:epoch initial)))
             "Unexpected initial cluster topology" {:views views})
    (doseq [[node keys slot] [[source (concat hot-keys (keys ledger)) hot-slot]
                              [observer [control-key] control-slot]]]
      (with-open [^StatefulRedisConnection connection (connect! redis (endpoints node) timeout-ms)]
        (let [^RedisCommands commands (.sync connection)]
          (expect! (zero? (.clusterCountKeysInSlot commands slot))
                   "Expected a clean slot before seeding" {:node node :slot slot})
          (doseq [k keys]
            (expect! (= slot (.clusterKeyslot commands k))
                     "Unexpected server key slot" {:key k :slot slot}))
          (when (= source node)
            (doseq [[k v] ledger]
              (expect! (= "OK" (.set commands k v)) "Could not seed key" {:key k}))))))
    {:status :ok :initial initial :views views :seeded (count ledger)}))

(defn- migrate! [redis {:keys [source target]} timeout-ms]
  (with-open [^StatefulRedisConnection connection (connect! redis (:endpoint source) timeout-ms)]
    (let [reply (clusterx! (.sync connection) (StatusOutput. StringCodec/UTF8)
                           "MIGRATE" hot-slot (:id target))]
      {:status (if (= "OK" reply) :ok :invalid) :reply reply})))

(defn- publish! [redis {:keys [source target observer endpoints timeout-ms]} initial]
  (let [views (topology redis endpoints timeout-ms)
        new-epoch (get-in views [target :epoch])]
    (if-not (and (> new-epoch (:epoch initial))
                 (expected-views? views [source target] (:target initial) (:observer initial) new-epoch))
      {:status :invalid :reason :handoff-not-visible :views views}
      (if (= [(:target initial)] (get-in views [observer :hot]))
        {:status :ok :publication :already-visible :views views :epoch new-epoch}
        (with-open [^StatefulRedisConnection connection (connect! redis (get-in initial [:observer :endpoint]) timeout-ms)]
          (let [reply (clusterx! (.sync connection) (StatusOutput. StringCodec/UTF8)
                                 "SETSLOT" hot-slot "NODE" (get-in initial [:target :id]) new-epoch)]
            {:status (if (= "OK" reply) :ok :invalid)
             :publication :explicit :views views :epoch new-epoch :reply reply}))))))

(defn- probe-moved [redis endpoint timeout-ms expected-endpoint]
  (let [probe (pinned-attempt! redis timeout-ms
                               {:f :read :value (independent/tuple (first hot-keys) nil)}
                               endpoint false)
        expected {:kind :moved :slot hot-slot :endpoint expected-endpoint}]
    (assoc probe :status (cond
                          (= expected (:redirect probe)) :ok
                          (or (:redirect probe) (contains? probe :reply)) :invalid
                          :else :error))))

(defn- audit-ledger [redis endpoint timeout-ms ledger]
  (with-open [^StatefulRedisConnection connection (connect! redis endpoint timeout-ms)]
    (let [^RedisCommands commands (.sync connection)]
      {:count (.clusterCountKeysInSlot commands hot-slot)
       :mismatches (into (sorted-map)
                         (keep (fn [[k v]]
                                 (let [actual (.get commands k)]
                                   (when (not= v actual)
                                     [k (if (nil? actual) :missing :wrong-value)]))))
                         ledger)})))

(defn- audit! [redis {:keys [nodes source observer endpoints timeout-ms] :as config}
               {:keys [target] :as initial} published]
  (let [views (topology redis endpoints timeout-ms)]
    (if-not (expected-views? views nodes target (:observer initial) (:epoch published))
      {:status :invalid :converged? false :views views}
      (let [ledger (seed-ledger config)
            redirects (into (sorted-map)
                            (for [node [source observer]]
                              [node (probe-moved redis (endpoints node) timeout-ms (:endpoint target))]))
            source-count (with-open [^StatefulRedisConnection connection (connect! redis (endpoints source) timeout-ms)]
                           (.clusterCountKeysInSlot (.sync connection) hot-slot))
            audit (audit-ledger redis (:endpoint target) timeout-ms ledger)]
        {:status (cond
                   (or (some #(= :invalid (:status %)) (vals redirects))
                       (not (zero? source-count))
                       (seq (:mismatches audit))
                       (not= (:count audit) (+ (count ledger) (count hot-keys)))) :invalid
                   (every? #(= :ok (:status %)) (vals redirects)) :ok
                   :else :error)
         :converged? true :views views :redirects redirects
         :source-count source-count :target-audit audit}))))

(defrecord Migration [redis config state]
  nemesis/Nemesis
  (setup! [this _] this)
  (invoke! [_ _ op]
    (let [{:keys [migration-timeout-ms]} config
          {:keys [prepare migrate publish]} @state
          initial (:initial prepare)
          f (:f op)
          result (try
                   (case f
                     :prepare (seed! @redis config)
                     :migrate (if (= :ok (:status prepare))
                                (migrate! @redis initial migration-timeout-ms)
                                {:status :skipped})
                     :publish (if (= :ok (:status migrate))
                                (publish! @redis config initial)
                                {:status :skipped})
                     :audit (if (= :ok (:status publish))
                              (audit! @redis config initial publish)
                              {:status :skipped}))
                   (catch RedisCommandExecutionException e
                     {:status (if (#{:migrate :publish} f) :invalid :error)
                      :error (error-data e)})
                   (catch Exception e
                     {:status :error :error (error-data e) :details (ex-data e)}))]
      (swap! state assoc f result)
      (assoc op :type :info :stage :complete :value result)))
  (teardown! [this _]
    (when (realized? redis)
      (.shutdown ^RedisClient @redis Duration/ZERO (Duration/ofSeconds 1)))
    this)
  nemesis/Reflection
  (fs [_] #{:prepare :migrate :publish :audit}))

(defn- data-op [f k phase id v start-endpoint]
  (let [control? (= k control-key)]
    (cond-> {:f f :op-id id :phase phase :slot (if control? control-slot hot-slot)
             :value (independent/tuple k v)}
      start-endpoint (assoc :start-endpoint start-endpoint))))

(defn- workloads [seed phase]
  (map (fn [i random]
         (let [selection (mod random 10)
               k (if (< selection 2) control-key (hot-keys (mod selection 2)))
               f (if (bit-test random 6) :read :write)
               id (str (name phase) "-" i)]
           (data-op f k phase id (when (= :write f) id) nil)))
       (range) (gen/rand-int-seq seed)))

(defn- admin-op [f]
  {:type :info :f f :op-id (name f) :stage :start :slot hot-slot})

(defn- generator [{:keys [source observer endpoints seed warmup time-limit rate]} state]
  (let [run (fn [phase seconds]
              (->> (workloads seed phase)
                   (gen/stagger (/ 1.0 rate))
                   (gen/time-limit seconds)))
        all-keys (conj hot-keys control-key)
        stale-start (fn [k] (endpoints (if (= k control-key) observer source)))]
    (gen/phases
      (gen/nemesis (admin-op :prepare))
      (delay
        (when (= :ok (get-in @state [:prepare :status]))
          (gen/phases
            (gen/clients (map (fn [k] (data-op :write k :initial (str "initial-" k) (str "seed-" k) nil))
                              all-keys))
            (gen/clients (run :warmup warmup))
            (gen/clients (run :migration time-limit)
                         [(admin-op :migrate) (admin-op :publish)])
            (gen/clients (map (fn [k] (data-op :read k :final (str "final-" k) nil (stale-start k)))
                              all-keys))
            (gen/nemesis (admin-op :audit))))))))

(defn- followed? [kind op]
  (some (fn [[from to]]
          (and (= kind (get-in from [:redirect :kind]))
               (= (:endpoint to) (get-in from [:redirect :endpoint]))
               (or (= :moved kind) (= "OK" (:asking to)))))
        (partition 2 1 (:attempts op))))

(defn migration-results [history]
  (let [admin-starts (into {} (for [op history
                                    :when (and (= :nemesis (:process op)) (= :start (:stage op)))]
                                [(:f op) op]))
        admin (into {} (for [op history
                             :when (and (= :nemesis (:process op)) (= :complete (:stage op)))]
                         [(:f op) op]))
        data (filter #(and (not= :invoke (:type %)) (#{:read :write} (:f %))) history)
        invocations (into {} (for [op history :when (= :invoke (:type op))]
                               [(:op-id op) (:time op)]))
        migration-start (get-in admin-starts [:migrate :time])
        migration-end (get-in admin [:migrate :time])
        hot-ok (filter #(and (= hot-slot (:slot %)) (= :ok (:type %))) data)
        overlapping (when (and migration-start migration-end)
                      (filter #(when-let [start (invocations (:op-id %))]
                                 (and (< migration-start (:time %)) (< start migration-end)))
                              hot-ok))
        final-reads (filter #(and (= :final (:phase %)) (= :ok (:type %))) data)
        coverage {:overlapping-read (boolean (some #(= :read (:f %)) overlapping))
                  :overlapping-write (boolean (some #(= :write (:f %)) overlapping))
                  :ask (boolean (some (partial followed? :ask) overlapping))
                  :moved (boolean (some #(and (= hot-slot (:slot %)) (followed? :moved %)) final-reads))
                  :final-read-all (= (set (conj hot-keys control-key)) (set (map (comp key :value) final-reads)))}
        statuses (into {} (map (fn [[f op]] [f (get-in op [:value :status])])) admin)
        invalid-redirects (mapv :op-id (filter #(= :invalid-redirect (:error %)) data))]
    {:valid? (cond
               (or (seq invalid-redirects) (some #{:invalid} (vals statuses))) false
               (and (every? #(= :ok (statuses %)) [:prepare :migrate :publish :audit])
                    (every? true? (vals coverage))) true
               :else :unknown)
     :coverage coverage
     :phases (into {} (map (fn [[f op]] [f (:value op)])) admin)
     :migration-duration-ns (when (and migration-start migration-end)
                              (- migration-end migration-start))
     :invalid-redirects invalid-redirects
     :outcomes (into {} (map (fn [[slot ops]] [slot (frequencies (map :type ops))])) (group-by :slot data))
     :redirects (frequencies (keep #(get-in % [:redirect :kind]) (mapcat :attempts data)))}))

(defn- linearizable-checker []
  (let [inner (independent/checker (checker/linearizable {:model (workload/strict-register)}))]
    (reify checker/Checker
      (check [_ test history opts]
        (checker/check inner test (history/filter (comp integer? :process) history) opts)))))

(defn profile [opts]
  (let [nodes (vec (or (:nodes opts) default-nodes))
        [source target observer] nodes
        port (or (:redis-port opts) (:port opts) 6480)
        hosts (merge (zipmap nodes nodes) (:migration-hosts opts))
        endpoints (or (:migration-endpoints opts)
                      (into (sorted-map) (for [node nodes] [node [(hosts node) port]])))
        config {:nodes nodes :source source :target target :observer observer
                :endpoints endpoints
                :timeout-ms (or (:redis-timeout-ms opts) 2000)
                :migration-timeout-ms (or (:migration-timeout-ms opts) 30000)
                :seed (or (:seed opts) 0)
                :seed-count (or (:migration-seed-count opts) 160)
                :seed-bytes (or (:migration-seed-bytes opts) 1024)
                :warmup (or (:migration-warmup opts) 10)
                :time-limit (or (:time-limit opts) 20)
                :rate (or (:rate opts) 50)}
        state (atom {})
        redis (delay (redis-client (:timeout-ms config)))
        initial-routes {hot-slot (endpoints source) control-slot (endpoints observer)}]
    (when-not (and (= 3 (count nodes)) (= 3 (count (distinct nodes))))
      (throw (ex-info "Migration profile requires three distinct primary nodes" {:nodes nodes})))
    {:client (->RoutedClient redis (set (vals endpoints)) initial-routes nil
                             (:timeout-ms config) (or (:migration-max-redirects opts) 4))
     :nemesis (->Migration redis config state)
     :generator (generator config state)
     :checker (checker/compose
                {:linearizable (linearizable-checker)
                 :migration (reify checker/Checker
                              (check [_ _ history _] (migration-results history)))})}))

(def workload profile)
