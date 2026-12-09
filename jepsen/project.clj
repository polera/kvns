(defproject kvns-jepsen "0.1.0"
  :description "Jepsen smoke tests for kvns"
  :dependencies [[org.clojure/clojure "1.12.0"]
                 [jepsen "0.3.9"]
                 [com.fasterxml.jackson.core/jackson-databind "2.16.1"]
                 [io.lettuce/lettuce-core "6.5.5.RELEASE"]]
  :main kvns.core
  :jvm-opts ["-Djava.awt.headless=true"])
