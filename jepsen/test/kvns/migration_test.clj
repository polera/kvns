(ns kvns.migration-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.client :as client]
            [jepsen.independent :as independent]
            [kvns.migration :as migration])
  (:import (java.io BufferedReader InputStreamReader OutputStreamWriter)
           (java.net InetAddress ServerSocket SocketException)
           (java.nio.charset StandardCharsets)))

(def ^:private source ["db1-data" 6480])
(def ^:private target ["db2-data" 6480])
(def ^:private slot 2663)
(def ^:private hot-key "{migration1}:hot-0")

(defn- write-op
  ([endpoint] (write-op endpoint "unique-value"))
  ([endpoint v]
   (cond-> {:f :write :op-id "test-write" :slot slot :value (independent/tuple hot-key v)}
     endpoint (assoc :start-endpoint endpoint))))

(defn- redirect [kind endpoint]
  {:phase :command :endpoint source :error :redis-error
   :redirect {:kind kind :slot slot :endpoint endpoint}})

(deftest rejects-invalid-and-excess-redirects
  (let [op (write-op source)
        calls (atom [])
        run (fn [attempt]
              (reset! calls [])
              (#'migration/route! (fn [_ endpoint ask?]
                                    (swap! calls conj [endpoint ask?])
                                    (attempt endpoint))
                                  #{source target} (atom {slot source}) 2 op))]
    (testing "Unexpected endpoints and slots never receive a command"
      (doseq [attempt [(redirect :moved ["other" 6480])
                       (assoc-in (redirect :ask target) [:redirect :slot] 17)]]
        (is (= :invalid-redirect (:error (run (constantly attempt)))))
        (is (= [[source false]] @calls))))
    (testing "The redirect limit bounds attempts, even when two nodes disagree"
      (is (= :redirect-limit (:error (run #(redirect :moved (if (= % source) target source))))))
      (is (= [[source false] [target false] [source false]] @calls)))))

(deftest moved-updates-routes-and-ask-does-not
  (doseq [[kind expected-route] [[:ask source] [:moved target]]]
    (let [routes (atom {slot source})
          calls (atom [])
          attempt (fn [_ endpoint ask?]
                    (swap! calls conj [endpoint ask?])
                    (if (= endpoint source)
                      (redirect kind target)
                      {:phase :command :endpoint endpoint :reply "OK"}))
          first-result (#'migration/route! attempt #{source target} routes 2 (write-op nil "v1"))
          second-result (#'migration/route! attempt #{source target} routes 2 (write-op nil "v2"))]
      (is (= :ok (:type first-result)))
      (is (= :ok (:type second-result)))
      (is (= expected-route (get @routes slot)))
      (is (= (if (= :ask kind)
               [[source false] [target true] [source false] [target true]]
               [[source false] [target false] [target false]])
             @calls)))))

(defn- listen [] (ServerSocket. 0 8 (InetAddress/getByName "127.0.0.1")))
(defn- endpoint [^ServerSocket listener] ["127.0.0.1" (.getLocalPort listener)])

(defn- read-command [^BufferedReader in]
  (when-let [header (.readLine in)]
    (mapv (fn [_]
            (.readLine in)
            (.readLine in))
          (range (parse-long (subs header 1))))))

(defn- serve! [^ServerSocket listener traffic respond]
  (future
    (try
      (doseq [id (range)]
        (with-open [socket (.accept listener)
                    in (BufferedReader. (InputStreamReader. (.getInputStream socket) StandardCharsets/UTF_8))
                    out (OutputStreamWriter. (.getOutputStream socket) StandardCharsets/UTF_8)]
          (loop []
            (when-let [[command & args :as request] (read-command in)]
              (let [reply (case command
                            "PING" "+PONG"
                            "CLIENT" "+OK"
                            (do (swap! traffic conj [id request]) (respond command args)))]
                (when reply
                  (.write out (str reply "\r\n"))
                  (.flush out)
                  (recur)))))))
      (catch SocketException e
        (when-not (.isClosed listener) (throw e))))))

(deftest lettuce-routes-ask-and-moved-on-the-wire
  (doseq [kind ["ASK" "MOVED"]]
    (with-open [src (listen) dst (listen)
                redis (#'migration/redis-client 1000)]
      (let [from (endpoint src)
            [host port :as to] (endpoint dst)
            sent-from (atom [])
            sent-to (atom [])
            src-task (serve! src sent-from (fn [_ _] (str "-" kind " " slot " " host ":" port)))
            dst-task (serve! dst sent-to (fn [_ _] "+OK"))
            c (client/open! (migration/->RoutedClient (delay redis) #{from to} {slot from} nil 1000 2)
                            {} "db1-ssh")
            result (client/invoke! c {} (write-op nil "unique-value"))]
        (is (= :ok (:type result)))
        (is (= to (:endpoint result)))
        (is (= [[0 ["SET" hot-key "unique-value"]]] @sent-from))
        (is (= (cond-> []
                 (= kind "ASK") (conj [0 ["ASKING"]])
                 true (conj [0 ["SET" hot-key "unique-value"]]))
               @sent-to))
        (is (= (keyword (.toLowerCase kind)) (get-in result [:attempts 0 :redirect :kind])))
        (.close src)
        (.close dst)
        (is (not= ::timeout (deref src-task 2000 ::timeout)))
        (is (not= ::timeout (deref dst-task 2000 ::timeout)))))))

(deftest lettuce-does-not-replay-an-ambiguous-set
  (with-open [listener (listen)
              redis (#'migration/redis-client 1000)]
    (let [node (endpoint listener)
          sent (atom [])
          task (serve! listener sent (fn [_ _] (when (> (count @sent) 1) "+OK")))
          c (client/open! (migration/->RoutedClient (delay redis) #{node} {slot node} nil 1000 2)
                          {} "db1-ssh")
          result (client/invoke! c {} (write-op nil "unique-value"))]
      (is (= :info (:type result)))
      (is (= :command (get-in result [:attempts 0 :phase])))
      (is (= [[0 ["SET" hot-key "unique-value"]]] @sent))
      (.close listener)
      (is (not= ::timeout (deref task 2000 ::timeout))))))

(deftest profile-maps-ssh-nodes-to-data-hosts
  (let [p (migration/profile {:nodes ["db1-ssh" "db2-ssh" "db3-ssh"]
                              :redis-port 6480
                              :migration-hosts {"db1-ssh" "db1-data"
                                                "db2-ssh" "db2-data"
                                                "db3-ssh" "db3-data"}})]
    (is (= #{["db1-data" 6480] ["db2-data" 6480] ["db3-data" 6480]}
           (:endpoints (:client p))))
    (is (= ["db1-data" 6480] (get-in p [:client :initial-routes 2663])))
    (is (= ["db3-data" 6480] (get-in p [:client :initial-routes 12069])))))

(deftest migration-checker-classifies-valid-unknown-and-invalid-histories
  (let [admin-start (fn [f t] {:type :info :process :nemesis :f f :stage :start :time t})
        admin-done (fn [f status t] {:type :info :process :nemesis :f f :stage :complete
                                     :time t :value {:status status}})
        complete-history [(admin-start :prepare 1) (admin-done :prepare :ok 2)
                          (admin-start :migrate 10)
                          {:type :invoke :process 0 :f :write :op-id "w1" :slot slot :time 12
                           :value (independent/tuple hot-key "w1")}
                          {:type :ok :process 0 :f :write :op-id "w1" :slot slot :time 15
                           :endpoint target :value (independent/tuple hot-key "w1")
                           :attempts [{:endpoint source :redirect {:kind :ask :slot slot :endpoint target}}
                                      {:endpoint target :asking "OK" :reply "OK"}]}
                          {:type :invoke :process 1 :f :read :op-id "r1" :slot slot :time 13
                           :value (independent/tuple hot-key nil)}
                          {:type :ok :process 1 :f :read :op-id "r1" :slot slot :time 16
                           :endpoint source :value (independent/tuple hot-key "w1")
                           :attempts [{:endpoint source :reply "w1"}]}
                          (admin-done :migrate :ok 20)
                          (admin-start :publish 21) (admin-done :publish :ok 22)
                          {:type :ok :process 0 :f :read :op-id "f0" :phase :final :slot slot :time 30
                           :endpoint target :value (independent/tuple "{migration1}:hot-0" "w1")
                           :attempts [{:endpoint source :redirect {:kind :moved :slot slot :endpoint target}}
                                      {:endpoint target :reply "w1"}]}
                          {:type :ok :process 0 :f :read :op-id "f1" :phase :final :slot slot :time 31
                           :endpoint target :value (independent/tuple "{migration1}:hot-1" "seed")
                           :attempts [{:endpoint target :reply "seed"}]}
                          {:type :ok :process 0 :f :read :op-id "fc" :phase :final :slot 12069 :time 32
                           :endpoint ["db3-data" 6480] :value (independent/tuple "{control}:hot" "seed")
                           :attempts [{:endpoint ["db3-data" 6480] :reply "seed"}]}
                          (admin-start :audit 40) (admin-done :audit :ok 41)]]
    (is (= true (:valid? (migration/migration-results complete-history))))
    (is (= :unknown (:valid? (migration/migration-results (take 2 complete-history)))))
    (is (= false (:valid? (migration/migration-results
                           (conj (pop complete-history) (admin-done :audit :invalid 41))))))))
