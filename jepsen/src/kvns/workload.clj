(ns kvns.workload
  (:require [clojure.set :as set]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.independent :as independent]
            [knossos.model :as model])
  (:import (io.lettuce.core ClientOptions RedisClient RedisCommandExecutionException RedisURI)
           (io.lettuce.core.api StatefulRedisConnection)
           (io.lettuce.core.api.sync RedisCommands)
           (io.lettuce.core.protocol ProtocolVersion)
           (java.time Duration)
           (java.util UUID)))

(defn token [] (str (UUID/randomUUID)))

(defrecord StrictRegister [value]
  knossos.model.Model
  (step [this op]
    (case (:f op)
      :write (StrictRegister. (:value op))
      :read (if (= value (:value op))
              this
              (model/inconsistent (str "expected " (pr-str value) ", read " (pr-str (:value op))))))))

(defn strict-register
  ([] (strict-register nil))
  ([value] (StrictRegister. value)))

(def pair-keys ["jepsen-pair/{pair}/left" "jepsen-pair/{pair}/right"])

(defn execute-pair [^RedisCommands commands op]
  (case (:f op)
    :read (let [result (.mget commands (into-array String pair-keys))]
            (assoc op :type :ok
                      :value (mapv #(.getValueOrElse ^io.lettuce.core.KeyValue % nil) result)))
    :write (do
             (.multi commands)
             (doseq [[k v] (map vector pair-keys (:value op))]
               (.set commands k v))
             (try
               (let [result (.exec commands)]
                 (cond
                   (.wasDiscarded result) (assoc op :type :fail :error :transaction-aborted)
                   (and (= 2 (.size result))
                        (every? #(= "OK" %) (map #(.get result %) (range (.size result)))))
                   (assoc op :type :ok :response ["OK" "OK"])
                   :else (assoc op :type :info :error :unexpected-exec-reply)))
               (catch Exception e
                 (assoc op :type :info
                           :error {:class (.getName (class e)) :message (.getMessage e)}))))))

(defn pair-generator []
  (gen/map (fn [op]
             (let [id (token)]
               (assoc op :op-id id :value (when (= :write (:f op)) [id id]))))
           (gen/mix [(gen/repeat {:f :read}) (gen/repeat {:f :write})])))

(defn execute-register [^RedisCommands commands op]
  (let [[k v] (:value op)]
    (case (:f op)
      :read (assoc op :type :ok :value (independent/tuple k (.get commands k)))
      :write (let [reply (.set commands k v)]
               (if (= "OK" reply)
                 (assoc op :type :ok :response reply)
                 (assoc op :type :info :error [:unexpected-set-reply reply]))))))

(defn execute-ledger [^RedisCommands commands keys-seen op]
  (let [[k v] (:value op)]
    (case (:f op)
      :write (do (swap! keys-seen conj k)
                 (let [reply (.set commands k v)]
                   (if (= "OK" reply)
                     (assoc op :type :ok :response reply)
                     (assoc op :type :info :error [:unexpected-set-reply reply]))))
      :audit (assoc op :type :ok :value [k (.get commands k)]))))

(defrecord RedisWorkloadClient [kind keys-seen node redis]
  client/Client
  (open! [this test node]
    (let [node (or (:data-host test) node)
          uri (-> (RedisURI/builder)
                  (.withHost (name node))
                  (.withPort (int (or (:redis-port test) (:port test) 6480)))
                  (.withTimeout (Duration/ofMillis (long (or (:redis-timeout-ms test) 2000))))
                  (.build))
          redis (RedisClient/create uri)]
      (.setOptions redis (-> (ClientOptions/builder)
                             (.autoReconnect false)
                             (.protocolVersion ProtocolVersion/RESP2)
                             (.build)))
      (assoc this :node node :redis redis)))
  (setup! [this _] this)
  (invoke! [_ test op]
    (let [endpoint [(name node) (or (:redis-port test) (:port test) 6480)]
          op (assoc op :endpoint endpoint)
          dispatched (volatile! false)]
      (when (= :ledger kind)
        (when (= :write (:f op))
          (swap! keys-seen conj (first (:value op)))))
      (try
        (with-open [^StatefulRedisConnection connection (.connect ^RedisClient redis)]
          (let [commands (.sync connection)]
            (vreset! dispatched true)
            (case kind
              :register (execute-register commands op)
              :pair (execute-pair commands op)
              :ledger (execute-ledger commands keys-seen op))))
        (catch RedisCommandExecutionException e
          (assoc op :type :fail :error (.getMessage e)))
        (catch Exception e
          (assoc op :type (if @dispatched :info :fail)
                    :error {:class (.getName (class e)) :message (.getMessage e)})))))
  (teardown! [this _] this)
  (close! [_ _]
    (when redis (.shutdown ^RedisClient redis))))

(defn register-generator []
  (gen/map (fn [op]
             (let [k (rand-nth ["jepsen-a/shared" "jepsen-b/shared"
                                "jepsen-a/{hot-1}" "jepsen-a/{hot-2}"])
                   id (token)]
               (assoc op :op-id id :value (independent/tuple k (when (= :write (:f op)) id)))))
           (gen/mix [(gen/repeat {:f :read}) (gen/repeat {:f :write})])))

(defn ledger-generator []
  (gen/map (fn [op]
             (let [id (token)]
               (assoc op :op-id id :value [(str "jepsen-ledger/" id) id])))
           (gen/repeat {:f :write})))

(defrecord AuditGenerator [keys-seen initialized? remaining]
  gen/Generator
  (op [_ test ctx]
    (let [remaining (if initialized?
                      remaining
                      (mapv (fn [k] {:f :audit :value [k nil] :op-id (str "audit-" k)})
                            (sort @keys-seen)))]
      (when-let [[op next] (gen/op remaining test ctx)]
        [op (AuditGenerator. keys-seen true next)])))
  (update [this _ _ _] this))

(defn audit-generator [keys-seen] (AuditGenerator. keys-seen false nil))

(defn ledger-results [history]
  (let [events (map-indexed vector history)
        writes (filter (fn [[_ op]] (= :write (:f op))) events)
        invocations (filter (fn [[_ op]] (= :invoke (:type op))) writes)
        completions (into {} (for [[_ op] writes :when (#{:ok :fail :info} (:type op))]
                               [(first (:value op)) op]))
        attempts (into {} (for [[_ op] invocations] [(first (:value op)) (second (:value op))]))
        duplicates (< (count attempts) (count invocations))
        acknowledged (into #{} (for [[k op] completions :when (= :ok (:type op))] k))
        possible (into #{} (for [[k _] attempts
                                 :let [completion (get completions k)]
                                 :when (not= :fail (:type completion))] k))
        audits (filter (fn [[_ op]] (= :audit (:f op))) events)
        audit-invocations (filter (fn [[_ op]] (= :invoke (:type op))) audits)
        audit-results (into {} (for [[_ op] audits :when (= :ok (:type op))]
                                 [(first (:value op)) (second (:value op))]))
        last-write (reduce max -1 (map first writes))
        quiescent? (every? (fn [[i _]] (> i last-write)) audit-invocations)
        missing-audits (set/difference (set (keys attempts)) (set (keys audit-results)))
        lost (if quiescent?
               (into #{} (filter #(and (contains? audit-results %)
                                       (nil? (get audit-results %))) acknowledged))
               #{})
        fabricated (if quiescent?
                     (into {} (for [[k v] audit-results
                                    :when (and (some? v)
                                               (or (not (contains? possible k))
                                                   (not= v (get attempts k))))]
                                [k v]))
                     {})
        invalid? (or (seq lost) (seq fabricated) duplicates)
        unknown? (or (empty? attempts) (empty? acknowledged) (seq missing-audits) (not quiescent?))]
    {:valid? (cond invalid? false unknown? :unknown :else true)
     :attempt-count (count attempts)
     :acknowledged-count (count acknowledged)
     :lost lost
     :fabricated fabricated
     :missing-audits missing-audits
     :duplicate-keys? duplicates
     :quiescent? quiescent?}))

(defn ledger-checker []
  (reify checker/Checker
    (check [_ _ history _] (ledger-results history))))

(defn workload [kind]
  (case kind
    :register {:client (->RedisWorkloadClient :register nil nil nil)
               :generator (register-generator)
               :checker (independent/checker
                          (checker/linearizable {:model (strict-register)}))}
    :pair {:client (->RedisWorkloadClient :pair nil nil nil)
           :generator (pair-generator)
           :checker (checker/linearizable {:model (strict-register [nil nil])})}
    (:ledger :crash-ledger) (let [keys-seen (atom #{})]
                              {:client (->RedisWorkloadClient :ledger keys-seen nil nil)
                               :generator (ledger-generator)
                               :final-generator (audit-generator keys-seen)
                               :checker (ledger-checker)})
    (throw (ex-info "Unknown workload" {:workload kind}))))
