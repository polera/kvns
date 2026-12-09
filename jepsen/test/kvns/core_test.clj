(ns kvns.core-test
  (:require [clojure.test :refer [deftest is testing]]
            [kvns.core :as core]))

(def ^:private options {:nodes ["n1"] :fault-count 1})

(def ^:private kill
  {:process :nemesis :type :info :f :kill :value 1})

(def ^:private restart
  {:process :nemesis :type :info :f :restart :value 1})

(def ^:private covered-crash
  [{:process 0 :type :invoke :f :write}
   {:process 0 :type :ok :f :write}
   kill
   (assoc kill :node "n1" :outcome {:status :killed :pid 100 :endpoint :connection-refused})
   {:process 1 :type :invoke :f :write}
   {:process 1 :type :fail :f :write}
   restart
   (assoc restart :node "n1" :outcome {:status :ready :pid 101 :started? true})
   {:process 2 :type :invoke :f :write}
   {:process 2 :type :ok :f :write}
   {:process :nemesis :type :info :f :heal}
   {:process :nemesis :type :info :f :heal :outcome {:status :ready :pid 101 :started? false}}])

(defn- coverage [events]
  (core/crash-coverage options (map-indexed #(assoc %2 :index %1) events)))

(deftest verified-crash-coverage
  (is (true? (:valid? (coverage covered-crash))))
  (testing "an invocation or a no-op restart is not evidence of a completed cycle"
    (is (= :unknown (:valid? (coverage (remove :outcome covered-crash)))))
    (is (= :unknown (:valid? (coverage (assoc-in covered-crash [7 :outcome :pid] 100)))))
    (is (= :unknown (:valid? (coverage (assoc-in covered-crash [7 :outcome :started?] false))))))
  (testing "the verified outage must intersect the workload"
    (let [result (coverage (concat (subvec covered-crash 0 4) (subvec covered-crash 6)))]
      (is (= :unknown (:valid? result)))
      (is (false? (get-in result [:cycles 0 :writes-while-down?])))))
  (testing "a successful audit cannot make up for absent acknowledgments around the crash"
    (let [result (coverage (assoc-in covered-crash [9 :f] :audit))]
      (is (= :unknown (:valid? result)))
      (is (false? (get-in result [:cycles 0 :post-restart-ack?])))))
  (testing "teardown healing is not a substitute for recorded recovery before audit"
    (is (= :unknown (:valid? (coverage (pop covered-crash)))))))
