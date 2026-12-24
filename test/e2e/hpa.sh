#!/usr/bin/env bash
# Kubernetes' own autoscaler, from requests to replicas: it reads the use of the pods from metrics-server, which reads
# it from vxlet, and the replicas that it asks for start from the memory of the first.
#   KUBECONFIG=~/.kube/config-vxlet-dev test/e2e/hpa.sh
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh
MOST=${MOST:-3}

desired() { k get hpa web -o 'jsonpath={.status.desiredReplicas}'; }

# A shell that keeps a random number in a variable, and a page that takes some work to make.
case_quiet() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Service
metadata: {name: web}
spec: {selector: {app: web}, ports: [{port: 80, targetPort: 8080}]}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}, annotations: {vxlet.dev/scale: fork}}
    spec:
      automountServiceAccountToken: false
      enableServiceLinks: false
      terminationGracePeriodSeconds: 1
      containers:
      - name: main
        image: $BUSYBOX
        resources: {requests: {cpu: 200m, memory: 256Mi}, limits: {cpu: '1', memory: 256Mi}}
        command:
        - sh
        - -c
        - |
          mkdir -p /tmp/www/cgi-bin
          printf '%s\n' '#!/bin/sh' 'i=0; while [ \$i -lt 20000 ]; do i=\$((i + 1)); done' 'printf "Content-Type: text/plain\r\n\r\n"; hostname' >/tmp/www/cgi-bin/work
          chmod +x /tmp/www/cgi-bin/work
          httpd -p 8080 -h /tmp/www
          number=\$(cat /proc/sys/kernel/random/uuid)
          while :; do echo "\$number" >/tmp/next && mv /tmp/next /tmp/page; sleep 1; done
        readinessProbe: {httpGet: {path: /cgi-bin/work, port: 8080}, periodSeconds: 2, timeoutSeconds: 5}
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata: {name: web}
spec:
  scaleTargetRef: {apiVersion: apps/v1, kind: Deployment, name: web}
  minReplicas: 1
  maxReplicas: $MOST
  metrics: [{type: Resource, resource: {name: cpu, target: {type: Utilization, averageUtilization: 50}}}]
  behavior: {scaleDown: {stabilizationWindowSeconds: 0}}
YAML
  rolled web
  eventually 120 sh -c 'kubectl -n "$NS" get hpa web -o json | jq -e ".status.currentMetrics[0].resource.current.averageUtilization != null" >/dev/null'
  same 1 "$(desired)" "how many replicas it wants without load"
}

case_load() {
  eventually 60 sh -c "kubectl vxlet points -n $NS -o json | jq -e '.items | any((.replicaSet | startswith(\"web-\")) and .state == \"pinned\")' >/dev/null"
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: visitors}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: $BUSYBOX
    resources: {limits: {cpu: '1', memory: 256Mi}}
    command: [sh, -c, 'for n in 1 2 3 4; do while :; do wget -T 20 -qO- http://web/cgi-bin/work || echo FAILED; done & done; wait']
YAML
  ready visitors
  local began=$SECONDS asked pod
  eventually 120 sh -c "[ \"\$(kubectl -n $NS get hpa web -o 'jsonpath={.status.desiredReplicas}')\" -gt 1 ]"
  asked=$((SECONDS - began))
  eventually 120 sh -c "[ \"\$(kubectl -n $NS get deployment web -o 'jsonpath={.status.readyReplicas}')\" = $MOST ]"
  echo "asked for more after $asked s, $MOST ready after $((SECONDS - began)) s"
  same 1 "$(for pod in $(k get pods -l app=web -o name); do k exec "$pod" -- cat /tmp/page; done | sort -u | wc -l | tr -d ' ')" "how many different memories the replicas have"
  # Every replica gets some of the requests, and none was lost on the way up.
  eventually 60 sh -c "[ \"\$(kubectl -n $NS logs visitors | grep '^web-' | sort -u | wc -l | tr -d ' ')\" = $MOST ]"
  same 0 "$(k logs visitors | grep -c -v '^web-' || true)" "how many requests failed"
}

case_calm() {
  k delete pod visitors >/dev/null
  eventually 150 sh -c "[ \"\$(kubectl -n $NS get pods -l app=web -o name | wc -l | tr -d ' ')\" = 1 ]"
  same 1 "$(desired)" "how many replicas it wants after the load"
}

command -v kubectl-vxlet >/dev/null || { echo "kubectl-vxlet is not on the PATH: make build, and put bin/ there" >&2; exit 2; }
kubectl get apiservice v1beta1.metrics.k8s.io >/dev/null || exit 2
suite quiet load calm
