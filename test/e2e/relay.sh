#!/usr/bin/env bash
# What the API server asks of the kubelet API, through the relay: figures of use, for kubectl top and autoscalers.
#   KUBECONFIG=~/.kube/config-vxlet-dev test/e2e/relay.sh
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh

proxy() { kubectl get --raw "/api/v1/nodes/$NODE/proxy/$1"; }

case_stats() {
  sleeper busy
  ready busy
  k exec busy -- sh -c 'timeout 3 sh -c "while :; do :; done"' || true
  eventually 30 sh -c "kubectl get --raw /api/v1/nodes/$NODE/proxy/stats/summary | jq -e --arg ns $NS '.pods[] | select(.podRef.namespace == \$ns and .podRef.name == \"busy\") | .cpu.usageCoreNanoSeconds > 1000000000 and .memory.workingSetBytes > 0' >/dev/null"
  proxy metrics/resource | has "container_cpu_usage_seconds_total{.*pod=\"busy\"" || fail "/metrics/resource does not have the pod"
}

case_pods() {
  proxy pods | jq -e --arg ns "$NS" '.items | any(.metadata.namespace == $ns and .metadata.name == "busy")' >/dev/null || fail "/pods does not have the pod"
}

case_top() {
  kubectl get apiservice v1beta1.metrics.k8s.io >/dev/null 2>&1 || skip "metrics-server is not there (deploy/metrics-server.yaml)"
  eventually 90 sh -c 'kubectl -n "$NS" top pod busy --no-headers | grep -q "^busy"'
  kubectl top node "$NODE" --no-headers | has "^$NODE" || fail "kubectl top node does not have it"
}

# Nobody without a certificate of the cluster gets an answer.
case_stranger() {
  sleeper stranger
  ready stranger
  local at said
  at=$(kubectl get node "$NODE" -o json | jq -r '(.status.addresses[] | select(.type == "InternalIP") | .address) + ":" + (.status.daemonEndpoints.kubeletEndpoint.Port | tostring)')
  k run curl --image="$CURL" --restart=Never --command -- curl -sk -m 10 -o /dev/null -w '%{http_code}' "https://$at/pods" >/dev/null
  k wait --for=jsonpath='{.status.phase}'=Succeeded pod/curl --timeout=60s >/dev/null || fail "curl did not end well: $(k logs curl)"
  said=$(k logs curl)
  same 401 "$said" "what a stranger gets from the kubelet API at $at"
}

suite stats pods top stranger
