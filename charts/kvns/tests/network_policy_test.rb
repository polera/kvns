require "fileutils"
require "minitest/autorun"
require "open3"
require "tmpdir"
require "yaml"

class NetworkPolicyTest < Minitest::Test
  CHART = File.expand_path("..", __dir__)

  def render(*values, chart: CHART)
    output, error, status = Open3.capture3(ENV.fetch("HELM", "helm"), "template", "test", chart, *values.flat_map { |value| ["--set", value] })
    assert status.success?, error
    YAML.load_stream(output).compact
  end

  def resource(resources, kind)
    resources.find { |item| item["kind"] == kind }
  end

  def test_disabled_by_default
    assert_nil resource(render, "NetworkPolicy")
  end

  def test_restricted_policy_matches_clients_and_cluster_init
    resources = render("networkPolicy.enabled=true", "networkPolicy.allowExternal=false", "mode=cluster", "config.port=7777")
    policy = resource(resources, "NetworkPolicy").fetch("spec")
    pods = resource(resources, "StatefulSet").dig("spec", "template", "metadata", "labels")
    job = resource(resources, "Job").dig("spec", "template", "metadata", "labels")
    selector = policy.dig("podSelector", "matchLabels")
    assert selector.all? { |key, value| pods[key] == value }
    refute selector.all? { |key, value| job[key] == value }
    assert_equal ["Ingress"], policy.fetch("policyTypes")
    assert_equal [{"port" => "resp", "protocol" => "TCP"}], policy.dig("ingress", 0, "ports")
    assert_equal "true", policy.dig("ingress", 0, "from", 0, "podSelector", "matchLabels", "test-kvns-client")
    assert policy.dig("ingress", 0, "from", 1, "podSelector", "matchLabels").all? { |key, value| job[key] == value }
    assert_equal 1, policy.fetch("ingress").length
    assert_equal 7777, resource(resources, "StatefulSet").dig("spec", "template", "spec", "containers", 0, "ports", 0, "containerPort")
  end

  def test_external_and_namespace_rules
    external = resource(render("networkPolicy.enabled=true"), "NetworkPolicy").fetch("spec")
    refute external.dig("ingress", 0).key?("from")
    assert_equal "metrics", external.dig("ingress", 1, "ports", 0, "port")
    restricted = resource(render("networkPolicy.enabled=true", "networkPolicy.allowExternal=false", "networkPolicy.ingressNSMatchLabels.team=apps", "networkPolicy.ingressNSPodMatchLabels.role=client"), "NetworkPolicy").fetch("spec")
    peer = restricted.dig("ingress", 0, "from", 2)
    assert_equal({"team" => "apps"}, peer.dig("namespaceSelector", "matchLabels"))
    assert_equal({"role" => "client"}, peer.dig("podSelector", "matchLabels"))
  end

  def test_extra_ingress_can_allow_metrics_from_monitoring_namespace
    resources = render("networkPolicy.enabled=true", "networkPolicy.allowExternal=false", "networkPolicy.extraIngress[0].ports[0].port=metrics", "networkPolicy.extraIngress[0].from[0].namespaceSelector.matchLabels.team=monitoring")
    rule = resource(resources, "NetworkPolicy").dig("spec", "ingress", 1)
    assert_equal "metrics", rule.dig("ports", 0, "port")
    assert_equal "monitoring", rule.dig("from", 0, "namespaceSelector", "matchLabels", "team")
  end

  def test_namespace_pod_labels_require_namespace_labels
    _, error, status = Open3.capture3(ENV.fetch("HELM", "helm"), "template", "test", CHART, "--set", "networkPolicy.enabled=true,networkPolicy.ingressNSPodMatchLabels.role=client")
    refute status.success?
    assert_includes error, "networkPolicy.ingressNSPodMatchLabels requires networkPolicy.ingressNSMatchLabels"
  end

  def test_raft_allows_only_peers_on_raft_port
    resources = render("networkPolicy.enabled=true", "networkPolicy.allowExternal=false", "mode=cluster", "raft.enabled=true", "raft.existingSecret=raft-auth")
    policy = resource(resources, "NetworkPolicy").fetch("spec")
    rule = policy.fetch("ingress").find { |entry| entry.dig("ports", 0, "port") == "raft" }
    assert_equal "cluster", rule.dig("from", 0, "podSelector", "matchLabels", "kvns.io/mode")
    refute rule.dig("from", 0, "podSelector", "matchLabels").key?("test-kvns-client")
  end

  def test_parent_chart_can_label_its_client_pods
    Dir.mktmpdir do |chart|
      FileUtils.mkdir_p([File.join(chart, "charts"), File.join(chart, "templates")])
      FileUtils.cp_r(CHART, File.join(chart, "charts", "kvns"))
      File.write(File.join(chart, "Chart.yaml"), <<~YAML)
        apiVersion: v2
        name: parent
        version: 0.1.0
        dependencies:
          - name: kvns
            alias: cache
            version: "*"
      YAML
      File.write(File.join(chart, "templates", "pod.yaml"), <<~YAML)
        apiVersion: v1
        kind: Pod
        metadata:
          name: client
          labels:
            {{ include "kvns.networkPolicy.clientLabel" .Subcharts.cache }}: "true"
        spec:
          containers:
            - name: client
              image: example.invalid/client
      YAML
      resources = render("cache.networkPolicy.enabled=true", "cache.networkPolicy.allowExternal=false", chart: chart)
      labels = resource(resources, "Pod").dig("metadata", "labels")
      selector = resource(resources, "NetworkPolicy").dig("spec", "ingress", 0, "from", 0, "podSelector", "matchLabels")
      assert_equal({"test-cache-client" => "true"}, selector)
      assert_equal selector, labels
    end
  end

  def test_client_label_fits_kubernetes_name_limit
    name = "a" * 63
    policy = resource(render("networkPolicy.enabled=true", "networkPolicy.allowExternal=false", "fullnameOverride=#{name}"), "NetworkPolicy")
    label = policy.dig("spec", "ingress", 0, "from", 0, "podSelector", "matchLabels").keys.first
    assert_equal 63, label.length
    assert label.end_with?("-client")
  end
end
