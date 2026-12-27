#!/usr/bin/env bash
# Pods with several containers, volumes in parts, and what a security context asks for.
#   KUBECONFIG=~/.kube/config-vxlet-dev test/e2e/containers.sh          ONLY="init sidecar" for some of it
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh

# yaml: makes what comes in.
yaml() { k apply -f - >/dev/null; }

# phase POD PHASE [SECONDS]
phase() { k wait --for="jsonpath={.status.phase}=$2" "pod/$1" --timeout="${3:-120}s" >/dev/null || fail "$1 is not $2: $(of "$1" '{.status}')"; }

# restarts POD CONTAINER
restarts() { of "$1" "{.status.containerStatuses[?(@.name==\"$2\")].restartCount}"; }

case_two() {
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: two}
spec:
  terminationGracePeriodSeconds: 2
  volumes: [{name: shared, emptyDir: {}}]
  containers:
  - name: web
    image: $NGINX
    volumeMounts: [{name: shared, mountPath: /usr/share/nginx/html}]
  - name: writer
    image: $BUSYBOX
    command: [sh, -c, 'echo written by the other >/out/index.html; echo ready to write; exec sleep infinity']
    env: [{name: WHO, value: writer}]
    volumeMounts: [{name: shared, mountPath: /out}]
YAML
  ready two
  same "written by the other" "$(k exec two -c writer -- wget -qO- -T 5 http://127.0.0.1/)" "what one serves and the other wrote"
  same writer "$(k exec two -c writer -- sh -c 'echo $WHO')" "the variable of the second container"
  same "" "$(k exec two -c web -- sh -c 'echo $WHO')" "the same variable in the first container"
  same "ready to write" "$(k logs two -c writer)" "the log of the second container"
  same "" "$(k logs two -c writer --tail=0)" "the log of the second container with --tail=0"
  ! k exec two -c writer -- ls /etc/nginx >/dev/null 2>&1 || fail "the second container sees the files of the first one's image"
  local code=0
  k exec two -c writer -- sh -c 'exit 7' 2>/dev/null || code=$?
  same 7 $code "the exit code from the second container"
  [ "$(k exec two -c web -- hostname)" = two ] && [ "$(k exec two -c writer -- hostname)" = two ] || fail "the containers have other hostnames"
  same "two two" "$(k exec two -c web -- printenv HOSTNAME) $(k exec two -c writer -- printenv HOSTNAME)" "the variable HOSTNAME of the containers"
}

case_init() {
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: init}
spec:
  terminationGracePeriodSeconds: 1
  volumes: [{name: shared, emptyDir: {}}]
  initContainers:
  - {name: one, image: $BUSYBOX, command: [sh, -c, 'sleep 2; echo one >>/shared/order'], volumeMounts: [{name: shared, mountPath: /shared}]}
  - {name: two, image: $BUSYBOX, command: [sh, -c, 'echo two >>/shared/order; echo said by two'], volumeMounts: [{name: shared, mountPath: /shared}]}
  containers:
  - {name: main, image: $BUSYBOX, command: [sh, -c, 'cat /shared/order; exec sleep infinity'], volumeMounts: [{name: shared, mountPath: /shared}]}
YAML
  ready init
  same "one two" "$(k logs init -c main | xargs)" "the order"
  same "said by two" "$(k logs init -c two)" "the log of an init container that has ended"
  same "Completed Completed" "$(of init '{.status.initContainerStatuses[*].state.terminated.reason}')" "how the init containers ended"
}

case_init_fails() {
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: broken}
spec:
  restartPolicy: Never
  initContainers: [{name: first, image: $BUSYBOX, command: [sh, -c, 'exit 3']}]
  containers: [{name: main, image: $BUSYBOX, command: [touch, /ran]}]
YAML
  phase broken Failed
  same 3 "$(of broken '{.status.initContainerStatuses[0].state.terminated.exitCode}')" "the exit code"
  same "" "$(of broken '{.status.containerStatuses[0].state.terminated.startedAt}')" "the start of the main container"
}

# A sidecar runs before the main container, and ends when a Job's work is done.
case_sidecar_job() {
  yaml <<YAML
apiVersion: batch/v1
kind: Job
metadata: {name: work}
spec:
  template:
    spec:
      restartPolicy: Never
      initContainers:
      - {name: proxy, image: $NGINX, restartPolicy: Always, startupProbe: {httpGet: {path: /, port: 80}, periodSeconds: 1}}
      containers:
      - {name: main, image: $BUSYBOX, command: [sh, -c, 'wget -qO- -T 5 http://127.0.0.1/ | grep -o -m1 nginx']}
YAML
  k wait --for=condition=Complete job/work --timeout=120s >/dev/null || fail "the Job is not done: $(k get pods -l job-name=work -o jsonpath='{.items[*].status}')"
  same nginx "$(k logs job/work -c main | head -n 1)" "what the main container got from its sidecar"
}

# One container's end does not disturb the others.
case_one_restarts() {
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: crash}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - {name: main, image: $BUSYBOX, command: [sleep, infinity]}
  - {name: crash, image: $BUSYBOX, command: [sh, -c, 'echo going; sleep 2; exit 5']}
YAML
  eventually 90 sh -c '[ "$(kubectl -n "$NS" get pod crash -o "jsonpath={.status.containerStatuses[?(@.name==\"crash\")].restartCount}")" -ge 2 ]'
  same 0 "$(restarts crash main)" "the restarts of the container that is well"
  same 5 "$(of crash '{.status.containerStatuses[?(@.name=="crash")].lastState.terminated.exitCode}')" "how the last run ended"
  k logs crash -c crash --previous | has going || fail "the log of the run before is not there"
}

case_liveness_of_one() {
  local dies
  for dies in main other; do
    yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: alive-$dies}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: $BUSYBOX
    command: [sh, -c, 'touch /tmp/ok-main; exec sleep infinity']
    livenessProbe: {exec: {command: [cat, /tmp/ok-main]}, periodSeconds: 1, failureThreshold: 2, initialDelaySeconds: 2}
  - name: other
    image: $BUSYBOX
    command: [sh, -c, 'touch /tmp/ok-other; exec sleep infinity']
    livenessProbe: {exec: {command: [cat, /tmp/ok-other]}, periodSeconds: 1, failureThreshold: 2, initialDelaySeconds: 2}
YAML
    ready "alive-$dies"
    k exec "alive-$dies" -c "$dies" -- rm "/tmp/ok-$dies"
    export POD=alive-$dies CONTAINER=$dies
    eventually 60 sh -c '[ "$(kubectl -n "$NS" get pod "$POD" -o "jsonpath={.status.containerStatuses[?(@.name==\"$CONTAINER\")].restartCount}")" = 1 ]'
    ready "alive-$dies"
    same 1 "$(of "alive-$dies" '{.status.containerStatuses[*].restartCount}' | tr ' ' '\n' | awk '{n += $1} END {print n}')" "the restarts of both together"
  done
}

case_grace_of_all() {
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: gentle}
spec:
  terminationGracePeriodSeconds: 20
  containers:
  - {name: main, image: $BUSYBOX, command: [sh, -c, 'trap "echo main ends; exit 0" TERM; echo up; while :; do sleep 0.2; done']}
  - {name: other, image: $BUSYBOX, command: [sh, -c, 'trap "echo other ends; exit 0" TERM; echo up; while :; do sleep 0.2; done']}
YAML
  ready gentle
  k logs -f gentle -c main >"$WORK/main" 2>/dev/null &
  local logs=$!
  k logs -f gentle -c other >"$WORK/other" 2>/dev/null &
  logs="$logs $!"
  sleep 1
  local began=$SECONDS
  k delete pod gentle --timeout=60s >/dev/null
  [ $((SECONDS - began)) -lt 15 ] || fail "it took $((SECONDS - began)) s, although both end at once"
  wait $logs || true # they end with the pod
  has "main ends" "$WORK/main" || fail "the main container was not told to end"
  has "other ends" "$WORK/other" || fail "the other container was not told to end"
}

case_usage_of_each() {
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: used}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - {name: main, image: $BUSYBOX, command: [sleep, infinity]}
  - {name: busy, image: $BUSYBOX, command: [sh, -c, 'while :; do :; done'], resources: {limits: {cpu: 500m}}}
YAML
  ready used
  kubectl get --raw /apis/metrics.k8s.io/v1beta1 >/dev/null 2>&1 || skip "there is no metrics-server here"
  eventually 120 sh -c 'kubectl -n "$NS" top pod used --containers --no-headers 2>/dev/null | grep -q " busy "'
  local busy
  busy=$(k top pod used --containers --no-headers | awk '$2 == "busy" {print $3}')
  [ "${busy%m}" -gt 200 ] || fail "the busy container uses $busy"
}

# A file and a directory of a volume, a place that is only read, and one volume at two places.
case_parts_of_volumes() {
  k create configmap parts --from-literal=one=1 --from-literal=two=2 >/dev/null
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: parts}
spec:
  terminationGracePeriodSeconds: 1
  volumes: [{name: map, configMap: {name: parts}}, {name: work, emptyDir: {}}]
  containers:
  - name: main
    image: $BUSYBOX
    command: [sleep, infinity]
    env: [{name: PLACE, value: by-name}]
    volumeMounts:
    - {name: map, mountPath: /etc/one.conf, subPath: one}
    - {name: work, mountPath: /a}
    - {name: work, mountPath: /b, readOnly: true}
    - {name: work, mountPath: /c, subPathExpr: \$(PLACE)}
YAML
  ready parts
  same 1 "$(k exec parts -- cat /etc/one.conf)" "the file of the ConfigMap"
  k exec parts -- test -f /etc/passwd || fail "the rest of /etc is gone"
  k exec parts -- sh -c 'echo x >/a/x; echo y >/c/y'
  same "x y" "$(k exec parts -- sh -c 'cat /b/x /b/by-name/y' | xargs)" "what the other places show"
  ! k exec parts -- touch /b/z 2>/dev/null || fail "the place that is only read can be written"
}

case_image_volume() {
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: image-volume}
spec:
  terminationGracePeriodSeconds: 1
  volumes: [{name: files, image: {reference: "$NGINX"}}]
  initContainers:
  - name: before
    image: $BUSYBOX
    command: [test, -f, /volume/etc/nginx/nginx.conf]
    volumeMounts: [{name: files, mountPath: /volume}]
  containers:
  - name: main
    image: $BUSYBOX
    command: [sleep, infinity]
    volumeMounts: [{name: files, mountPath: /volume}]
  - name: other
    image: $BUSYBOX
    command: [sleep, infinity]
    volumeMounts: [{name: files, mountPath: /conf, subPath: etc/nginx}]
YAML
  ready image-volume
  local whole part
  whole=$(k exec image-volume -c main -- md5sum /volume/etc/nginx/nginx.conf | cut -d' ' -f1)
  part=$(k exec image-volume -c other -- md5sum /conf/nginx.conf | cut -d' ' -f1)
  [ -n "$whole" ] || fail "the first container does not see the file"
  same "$whole" "$part" "the file in the second container"
  ! k exec image-volume -c main -- touch /volume/new 2>/dev/null || fail "the first container can write to the volume"
  ! k exec image-volume -c other -- touch /conf/new 2>/dev/null || fail "the second container can write to the volume"
}

case_security_context() {
  k create secret generic key --from-literal=id=hunter2 >/dev/null
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: strict}
spec:
  terminationGracePeriodSeconds: 1
  securityContext: {runAsUser: 1000, runAsGroup: 1000, fsGroup: 2000, supplementalGroups: [3000]}
  volumes: [{name: key, secret: {secretName: key, defaultMode: 0400}}, {name: work, emptyDir: {}}]
  containers:
  - name: main
    image: $BUSYBOX
    command: [sh, -c, 'id; grep -E "CapEff|NoNewPrivs" /proc/self/status; exec sleep infinity']
    securityContext: {readOnlyRootFilesystem: true, allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
    volumeMounts: [{name: key, mountPath: /key}, {name: work, mountPath: /work}]
  - {name: other, image: $BUSYBOX, command: [sleep, infinity], volumeMounts: [{name: key, mountPath: /key}, {name: work, mountPath: /work}]}
YAML
  ready strict
  local said container
  said=$(k logs strict -c main)
  has "uid=1000 gid=1000 groups=.*2000.*3000" <<<"$said" || fail "the user or the groups: $said"
  has -E "CapEff:[[:space:]]*0+$" <<<"$said" || fail "the capabilities: $said"
  has -E "NoNewPrivs:[[:space:]]*1" <<<"$said" || fail "new privileges: $said"
  for container in main other; do
    same hunter2 "$(k exec strict -c $container -- cat /key/id)" "the secret that the group may read, in $container"
    k exec strict -c $container -- sh -c "echo x >/work/$container" || fail "$container cannot write to the volume of its group"
    same 2000 "$(k exec strict -c $container -- stat -c %g /work/$container)" "the group of a file that $container made"
  done
  # As with Docker and k3s, a user without any capability may do these two. The ping of busybox does not try the second.
  k exec strict -c main -- sh -c 'httpd -f -p 80 -h /work & sleep 1; wget -qO- http://127.0.0.1/main; kill $!' | has '^x$' || fail "it cannot listen on port 80"
  k exec strict -c main -- cat /proc/sys/net/ipv4/ping_group_range | has "^0[[:space:]]*2147483647$" || fail "it cannot send a ping"
  ! k exec strict -c main -- touch /file 2>/dev/null || fail "the root file system can be written"
}

# What a pod's own address and its last words are.
case_told_of_itself() {
  yaml <<YAML
apiVersion: v1
kind: Pod
metadata: {name: itself}
spec:
  restartPolicy: Never
  containers:
  - name: main
    image: $BUSYBOX
    command: [sh, -c, 'echo "my address is \$IP"; exit 1']
    env: [{name: IP, valueFrom: {fieldRef: {fieldPath: status.podIP}}}]
    terminationMessagePolicy: FallbackToLogsOnError
YAML
  phase itself Failed
  same "my address is $(of itself '{.status.podIP}')" "$(of itself '{.status.containerStatuses[0].state.terminated.message}' | xargs)" "the last words"
}

EACH_ALONE=1 # no case needs the pods of another
suite two init init_fails sidecar_job one_restarts liveness_of_one grace_of_all usage_of_each parts_of_volumes image_volume security_context told_of_itself
