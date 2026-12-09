(ns kvns.workload-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.client :as client]
            [jepsen.history :as history]
            [jepsen.independent :as independent]
            [knossos.linear :as linear]
            [kvns.workload :as workload]))

(defn linearizable? [model operations]
  (:valid? (linear/analysis model (history/history operations))))

(deftest register-model-checks-nil-and-ambiguous-writes
  (let [write {:process 0 :f :write :value "v"}
        read {:process 1 :f :read}]
    (is (true? (linearizable? (workload/strict-register)
                              [(assoc write :type :invoke)
                               (assoc write :type :ok)
                               (assoc read :type :invoke :value nil)
                               (assoc read :type :ok :value "v")])))
    (is (false? (linearizable? (workload/strict-register)
                               [(assoc write :type :invoke)
                                (assoc write :type :ok)
                                (assoc read :type :invoke :value nil)
                                (assoc read :type :ok :value nil)])))
    (is (true? (linearizable? (workload/strict-register)
                              [(assoc write :type :invoke)
                               (assoc write :type :info)
                               (assoc read :type :invoke :value nil)
                               (assoc read :type :ok :value "v")])))))

(deftest pair-model-rejects-partial-writes
  (let [write {:process 0 :f :write :value ["v" "v"]}
        read {:process 1 :f :read}]
    (is (true? (linearizable? (workload/strict-register [nil nil])
                              [(assoc write :type :invoke) (assoc write :type :ok)
                               (assoc read :type :invoke :value nil)
                               (assoc read :type :ok :value ["v" "v"])])))
    (is (false? (linearizable? (workload/strict-register [nil nil])
                               [(assoc write :type :invoke) (assoc write :type :ok)
                                (assoc read :type :invoke :value nil)
                                (assoc read :type :ok :value ["v" nil])])))))

(deftest ledger-durability-and-audit-coverage
  (let [write {:process 0 :f :write :value ["key" "value"]}
        audit {:process 1 :f :audit :value ["key" nil]}
        base [(assoc write :type :invoke) (assoc write :type :ok)
              (assoc audit :type :invoke)]]
    (is (= true (:valid? (workload/ledger-results
                           (conj base (assoc audit :type :ok :value ["key" "value"]))))))
    (is (= false (:valid? (workload/ledger-results
                            (conj base (assoc audit :type :ok))))))
    (is (= false (:valid? (workload/ledger-results
                            (conj base (assoc audit :type :ok :value ["key" "fabricated"]))))))
    (is (= :unknown (:valid? (workload/ledger-results
                               (conj base (assoc audit :type :info))))))
    (is (= :unknown (:valid? (workload/ledger-results
                               [(assoc audit :type :invoke)
                                (assoc write :type :invoke) (assoc write :type :ok)
                                (assoc audit :type :ok :value ["key" "value"])]))))
    (is (= :unknown (:valid? (workload/ledger-results
                               [(assoc write :type :invoke) (assoc write :type :info)
                                (assoc audit :type :invoke) (assoc audit :type :ok)]))))))

(deftest lettuce-integration
  (when-let [port (System/getenv "KVNS_TEST_REDIS_PORT")]
    (let [test {:redis-port (Integer/parseInt port)}
          register (client/open! (:client (workload/workload :register)) test "127.0.0.1")
          pair (client/open! (:client (workload/workload :pair)) test "127.0.0.1")
          id (workload/token)
          a (str "jepsen-test-a/" id)
          b (str "jepsen-test-b/" id)]
      (try
        (is (= :ok (:type (client/invoke! register test
                                          {:f :write :value (independent/tuple a id)}))))
        (is (= id (val (:value (client/invoke! register test
                                                {:f :read :value (independent/tuple a nil)})))))
        (is (nil? (val (:value (client/invoke! register test
                                                {:f :read :value (independent/tuple b nil)})))))
        (is (= :ok (:type (client/invoke! pair test {:f :write :value [id id]}))))
        (is (= [id id] (:value (client/invoke! pair test {:f :read}))))
        (finally
          (client/close! pair test)
          (client/close! register test))))))
