(ns kvns.core
  (:gen-class)
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.checker.timeline :as timeline]
            [jepsen.cli :as cli]
            [jepsen.control.sshj :as sshj]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as nemesis]
            [jepsen.tests :as tests]
            [jepsen.util :as util]
            [kvns.db :as db]
            [kvns.cluster-core :as cluster-core]
            [kvns.workload :as workload]))

(defn- crash? [options]
  (= :crash-ledger (:workload options)))

(defn- operation? [f type]
  (fn [op] (and (integer? (:process op)) (= f (:f op)) (= type (:type op)))))

(defn- in-window? [indexes after before]
  (boolean (some #(< after % before) indexes)))

(defn- elapsed-ms [start end]
  (when (and (:time start) (:time end))
    (/ (- (:time end) (:time start)) 1e6)))

(defn crash-coverage [{:keys [nodes fault-count]} history]
  (let [node (first nodes)
        events (filter #(= :nemesis (:process %)) history)
        by-cycle (group-by :value events)
        attempts (mapv :index (filter (operation? :write :invoke) history))
        acks (mapv :index (filter (operation? :write :ok) history))
        last-index (inc (or (:index (last history)) -1))
        event (fn [cycle f status]
                (first (filter #(and (= f (:f %)) (= status (get-in % [:outcome :status])))
                               (get by-cycle cycle))))
        cycles (mapv
                 (fn [cycle]
                   (let [start-kill (event cycle :kill nil)
                         kill (event cycle :kill :killed)
                         start-restart (event cycle :restart nil)
                         restart (event cycle :restart :ready)
                         previous (event (dec cycle) :restart :ready)
                         following (event (inc cycle) :kill nil)
                         killed-pid (get-in kill [:outcome :pid])
                         restarted-pid (get-in restart [:outcome :pid])
                         verified? (and start-kill kill start-restart restart
                                        (= node (:node kill) (:node restart))
                                        (integer? killed-pid) (integer? restarted-pid)
                                        (not= killed-pid restarted-pid)
                                        (= :connection-refused (get-in kill [:outcome :endpoint]))
                                        (true? (get-in restart [:outcome :started?]))
                                        (< (:index start-kill) (:index kill) (:index start-restart) (:index restart)))
                         pre-ack? (and start-kill (in-window? acks (get previous :index -1) (:index start-kill)))
                         writes-while-down? (and verified?
                                                 (in-window? attempts (:index kill) (:index start-restart)))
                         post-ack? (and restart
                                        (in-window? acks (:index restart) (get following :index last-index)))]
                     {:cycle cycle :killed-pid killed-pid :restarted-pid restarted-pid
                      :verified-down-ms (elapsed-ms kill start-restart)
                      :restart-ms (elapsed-ms start-restart restart)
                      :verified? (boolean verified?) :pre-crash-ack? (boolean pre-ack?)
                      :writes-while-down? (boolean writes-while-down?) :post-restart-ack? (boolean post-ack?)
                      :covered? (boolean (and verified? pre-ack? writes-while-down? post-ack?))}))
                 (range 1 (inc fault-count)))
        errors (filterv #(or (= :error (get-in % [:outcome :status])) (:exception %)) events)
        healed? (= :ready (get-in (event nil :heal :ready) [:outcome :status]))]
    {:valid? (if (and healed? (empty? errors) (every? :covered? cycles)) true :unknown)
     :expected-cycles fault-count
     :covered-cycles (count (filter :covered? cycles))
     :cycles cycles :healed? healed? :nemesis-errors errors}))

(defn- coverage-checker []
  (reify checker/Checker
    (check [_ test history _]
      (if (crash? test)
        (crash-coverage test history)
        (let [reads (count (filter (operation? :read :ok) history))
              writes (count (filter (operation? :write :ok) history))
              unsuccessful (count (filter #(and (integer? (:process %))
                                                 (#{:info :fail} (:type %))) history))]
          {:valid? (if (and (pos? reads) (pos? writes) (zero? unsuccessful)) true :unknown)
           :reads reads :writes writes :unsuccessful unsuccessful})))))

(defn- stats-checker []
  (let [stats (checker/stats)]
    (reify checker/Checker
      (check [_ test history opts]
        (assoc (checker/check stats test history opts) :valid? true)))))

(defn- safety-checker [safety limit]
  (reify checker/Checker
    (check [_ test history opts]
      (util/timeout (* 1000 limit) {:valid? :unknown :error :checker-timeout}
        (checker/check safety test history opts)))))

(defn- fault-schedule [{:keys [seed time-limit fault-count fault-duration]}]
  (let [weights (mapv #(+ 0.75 (* 0.5 %)) (take (inc fault-count) (gen/rand-seq seed)))
        live-time (- time-limit (* fault-count fault-duration))
        gaps (map #(* % (/ live-time (reduce + weights))) weights)]
    (mapcat (fn [id gap]
              [(gen/sleep gap)
               {:type :info :f :kill :value id}
               (gen/sleep fault-duration)
               {:type :info :f :restart :value id}])
            (range 1 (inc fault-count)) gaps)))

(defn smoke-test [{:keys [nodes data-host seed rate time-limit audit-time-limit checker-timeout]
                   :as options}]
  (let [seed (or seed (System/currentTimeMillis))
        test (assoc options :data-host (or data-host (first nodes)) :seed seed)
        crash? (crash? test)
        {:keys [client generator final-generator checker]} (workload/workload (:workload test))
        clients (gen/delay (/ 1.0 rate) generator)
        generator (if crash?
                    (gen/phases
                      (gen/time-limit time-limit (gen/clients clients (fault-schedule test)))
                      (gen/nemesis {:type :info :f :heal})
                      (gen/clients (gen/time-limit audit-time-limit final-generator)))
                    (gen/time-limit time-limit (gen/clients clients)))]
    (when (and crash? (nil? final-generator))
      (throw (ex-info "Crash ledger is missing its final audit generator" {})))
    (merge tests/noop-test test
           {:name (str "kvns-" (name (:workload test)) "-" (name (:persistence test)))
            :remote (sshj/remote)
            :db (db/db)
            :client client
            :redis-port db/port
            :port db/port
            :nemesis (if crash? (db/crash-nemesis) nemesis/noop)
            :generator generator
            :checker (checker/compose {:safety (safety-checker checker checker-timeout)
                                       :coverage (coverage-checker)
                                       :stats (stats-checker)
                                       :timeline (timeline/html)})})))

(def ^:private workloads #{:register :pair :crash-ledger :ha :migration})
(def ^:private cluster-workloads #{:ha :migration})

(defn- kvns-test [options]
  (if (cluster-workloads (:workload options))
    (cluster-core/cluster-test options)
    (smoke-test options)))
(def ^:private persistence-modes #{:off :sync_all :sync_data})
(def ^:private default-nodes ["n1"])

(def opt-spec
  [(cli/repeated-opt "-n" "--node HOSTNAME" "Hostname for SSH control" default-nodes)
   [nil "--workload KIND" "Workload: register, pair, crash-ledger, ha, or migration"
    :default :register :parse-fn keyword :validate [workloads (cli/one-of workloads)]]
   [nil "--ha-raft-port PORT" "Raft RPC port for the HA workload"
    :parse-fn parse-long :validate [#(and % (<= 1 % 65535)) "Must be a valid TCP port"]]
   [nil "--ha-raft-token TOKEN" "Raft RPC auth token (at least 32 printable ASCII characters)"
    :validate [#(boolean (re-matches #"[\x21-\x7e]{32,}" %)) "Must be at least 32 printable ASCII characters"]]
   [nil "--persistence MODE" "Persistence: off (clean workload default), sync_all (crash default), sync_data"
    :parse-fn keyword :validate [persistence-modes (cli/one-of persistence-modes)]]
   [nil "--data-host HOST" "Data-plane hostname when different from the SSH node"
    :validate [(complement str/blank?) "Must not be blank"]]
   [nil "--seed LONG" "Seed for scheduling the crash cycles; does not reproduce thread scheduling"
    :parse-fn #(Long/parseLong %)]
   [nil "--concurrency NUMBER" "Number of workers (or a multiple of the node count, e.g. 8n)"
    :default "8" :validate [#(re-matches #"[1-9]\d*n?" %) "Must be a positive integer, optionally followed by n"]]
   [nil "--rate HZ" "Aggregate workload operations per second"
    :default 50 :parse-fn #(Long/parseLong %) :validate [pos? "Must be positive"]]
   [nil "--fault-count NUMBER" "Number of required SIGKILL/restart cycles"
    :default 2 :parse-fn #(Long/parseLong %) :validate [pos? "Must be positive"]]
   [nil "--fault-duration SECONDS" "Seconds to leave the process stopped each cycle"
    :default 3 :parse-fn #(Long/parseLong %) :validate [pos? "Must be positive"]]
   [nil "--audit-time-limit SECONDS" "Seconds to dispatch the final crash-ledger audit reads"
    :default 30 :parse-fn #(Long/parseLong %) :validate [pos? "Must be positive"]]
   [nil "--checker-timeout SECONDS" "Mark the safety check inconclusive after this duration"
    :default 120 :parse-fn #(Long/parseLong %) :validate [pos? "Must be positive"]]])

(defn- parse-options [{:keys [options] :as parsed}]
  (let [{:keys [node nodes nodes-file]} options
        parsed (if (and (identical? node default-nodes) (or nodes nodes-file))
                 (update parsed :options dissoc :node)
                 parsed)
        {:keys [options arguments errors] :as parsed} (cli/test-opt-fn parsed)
        crash? (crash? options)
        {:keys [nodes time-limit fault-count fault-duration persistence workload]}
        options
        expected-nodes (case workload :ha 6 :migration 3 1)
        persistence (or persistence (if crash? :sync_all :off))]
    (assoc parsed
           :options (assoc options :persistence persistence)
           :errors (cond-> (vec errors)
                     (seq arguments)
                     (conj (str "Unexpected positional arguments: " (str/join " " arguments)))
                     (not= expected-nodes (count nodes))
                     (conj (str "The " (name workload) " workload requires exactly " expected-nodes " nodes"))
                     (get-in options [:ssh :dummy?])
                     (conj "This test requires SSH control of the database")
                     (and crash? (= :off persistence))
                     (conj "The crash ledger requires sync_all or sync_data persistence")
                     (and crash? (< time-limit (+ (inc fault-count) (*' fault-count fault-duration))))
                     (conj "The test window must allow the requested fault cycles and live traffic between them")))))

(defn -main [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn kvns-test
                                        :usage (cli/test-usage)
                                        :opt-spec opt-spec
                                        :opt-fn* parse-options})
                   (cli/serve-cmd))
            args))
