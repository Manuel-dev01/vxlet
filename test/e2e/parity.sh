#!/usr/bin/env bash
# What kubectl and a pod may expect of any node: logs, exec, port-forward, files, variables, restarts, probes.
#   KUBECONFIG=~/.kube/config-vxlet-dev test/e2e/parity.sh          ONLY="logs exec_tty" for some of it
cd "$(dirname "$0")/../.."
source test/e2e/lib.sh

case_logs() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: talker}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: $BUSYBOX
    command: [sh, -c, 'echo first; echo host-\$HOSTNAME; echo to-stderr >&2; i=0; while :; do i=\$((i+1)); echo line-\$i; sleep 1; done']
YAML
  ready talker
  eventually 20 sh -c 'kubectl -n "$NS" logs talker | grep -q line-3'
  k logs talker | has -x first || fail "the first line is not there"
  k logs talker | has -x host-talker || fail "the command has another HOSTNAME: $(k logs talker | grep host-)"
  k logs talker | has -x to-stderr || fail "stderr is not there"
  same 1 "$(k logs talker --tail=1 | wc -l | tr -d ' ')" "the number of lines of --tail=1"
  k logs talker --timestamps --tail=1 | has -E '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[^ ]+ line-' || fail "no timestamp: $(k logs talker --timestamps --tail=1)"
  ! k logs talker --since=2s | has -x first || fail "--since=2s gives the first line"
  local before after
  before=$(k logs talker --tail=1)
  after=$( (timeout 5 kubectl -n "$NS" logs -f talker --tail=1 || true) | tail -n 1)
  [ "$before" != "$after" ] || fail "logs -f gives nothing new in 5 s"
  same "" "$(k logs talker --tail=0)" "the log of --tail=0"
  after=$(timeout 5 kubectl -n "$NS" logs -f talker --tail=0 || true)
  has -E '^line-' <<<"$after" || fail "logs -f --tail=0 gives nothing new in 5 s"
  ! has -x first <<<"$after" || fail "logs -f --tail=0 gives the old lines"
}

case_exec() {
  sleeper shell
  ready shell
  same "a b" "$(k exec shell -- echo a b)" "the output"
  local code=0
  same shell "$(k exec shell -- printenv HOSTNAME)" "the variable HOSTNAME"
  k exec shell -- sh -c 'exit 7' 2>/dev/null || code=$?
  same 7 $code "the exit code"
  same 65536 "$(head -c 65536 /dev/zero | k exec -i shell -- wc -c | tr -d ' ')" "the size of what came in"
  same err "$(k exec shell -- sh -c 'echo out; echo err >&2' 2>&1 >/dev/null)" "stderr"
}

case_exec_tty() {
  command -v script >/dev/null || skip "script is not installed here"
  sleeper tty
  ready tty
  local said
  said=$(script -qec "stty rows 41 cols 107; kubectl -n $NS exec -it tty -- sh -c 'tty; sleep 1; stty size'" /dev/null </dev/null)
  grep -q '/dev/' <<<"$said" || fail "no terminal: $said"
  grep -q '41 107' <<<"$said" || fail "the terminal has another size: $said"
}

case_copy() {
  sleeper copy
  ready copy
  head -c 3000000 /dev/urandom >"$WORK/there"
  k cp "$WORK/there" copy:/tmp/file >/dev/null
  k cp copy:/tmp/file "$WORK/back" >/dev/null
  cmp "$WORK/there" "$WORK/back" || fail "the file came back changed"
}

case_port_forward() {
  k run web --image="$NGINX" --restart=Never >/dev/null
  ready web
  k port-forward pod/web :80 >"$WORK/forward" 2>&1 &
  local forward=$! port
  # shellcheck disable=SC2064 # now: the variable is gone when the trap runs
  trap "kill $forward 2>/dev/null" EXIT
  eventually 10 grep -q 'Forwarding from 127' "$WORK/forward"
  port=$(sed -n 's/.*127.0.0.1:\([0-9]*\) .*/\1/p' "$WORK/forward")
  for _ in 1 2 3; do curl -sf -m 5 "http://127.0.0.1:$port/" | has nginx || fail "no answer through the port"; done
}

case_variables() {
  k create configmap settings --from-literal=MODE=fast --from-literal=LEVEL=3 >/dev/null
  k create secret generic login --from-literal=PASSWORD='p a$s' >/dev/null
  sleeper vars "    envFrom:
    - configMapRef: {name: settings}
    env:
    - {name: LEVEL, value: '4'}
    - {name: PASSWORD, valueFrom: {secretKeyRef: {name: login, key: PASSWORD}}}
    - {name: URL, value: 'pg://\$(PASSWORD)@db'}
    - {name: POD, valueFrom: {fieldRef: {fieldPath: metadata.name}}}
    - {name: MEMORY, valueFrom: {resourceFieldRef: {resource: limits.memory}}}
    resources: {limits: {cpu: '1', memory: 512Mi}}"
  ready vars
  same 'fast|4|p a$s|pg://p a$s@db|vars|536870912' "$(k exec vars -- sh -c 'echo "$MODE|$LEVEL|$PASSWORD|$URL|$POD|$MEMORY"')" "the variables"
}

case_files() {
  k create secret generic key --from-literal=id=hunter2 >/dev/null
  head -c 675000 /dev/urandom | base64 -w 0 >"$WORK/big" # 900,000 characters
  k create configmap big --from-file=big="$WORK/big" >/dev/null
  k create configmap live --from-literal=value=one >/dev/null
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: files, labels: {a: b}}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: $BUSYBOX
    command: [sleep, infinity]
    volumeMounts:
    - {name: key, mountPath: /key}
    - {name: big, mountPath: /big}
    - {name: live, mountPath: /live}
    - {name: about, mountPath: /about}
    - {name: empty, mountPath: /empty}
  volumes:
  - {name: key, secret: {secretName: key, defaultMode: 0400}}
  - {name: big, configMap: {name: big}}
  - {name: live, configMap: {name: live}}
  - {name: about, downwardAPI: {items: [{path: labels, fieldRef: {fieldPath: metadata.labels}}]}}
  - {name: empty, emptyDir: {}}
YAML
  ready files
  same hunter2 "$(k exec files -- cat /key/id)" "the secret file"
  same 400 "$(k exec files -- stat -L -c %a /key/id)" "its mode"
  same "$(sha256sum <"$WORK/big")" "$(k exec files -- sh -c 'sha256sum </big/big')" "the sum of the large file"
  same 'a="b"' "$(k exec files -- cat /about/labels)" "the labels file"
  k exec files -- sh -c 'echo x >/empty/x && cat /empty/x' >/dev/null || fail "the emptyDir cannot be written"
  k patch configmap live -p '{"data":{"value":"two"}}' >/dev/null
  eventually 90 sh -c '[ "$(kubectl -n "$NS" exec files -- cat /live/value)" = two ]'
}

# A volume of files is a mount, in memory and only to be read, and not files among those of the image. Another volume
# can be inside of it.
case_files_mounted() {
  k create configmap site --from-literal=ours.conf='server { listen 8080; }' >/dev/null
  k create secret generic key2 --from-literal=id=hunter2 >/dev/null
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: mounted}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: $NGINX
    volumeMounts:
    - {name: site, mountPath: /etc/nginx/conf.d}
    - {name: key, mountPath: /etc/nginx/conf.d/keys/tls}
    - {name: key, mountPath: /run/secrets}
    - {name: work, mountPath: /etc/nginx/conf.d/work}
  volumes: [{name: site, configMap: {name: site}}, {name: key, secret: {secretName: key2}}, {name: work, emptyDir: {}}]
YAML
  ready mounted
  same "keys ours.conf work" "$(k exec mounted -- ls /etc/nginx/conf.d | xargs)" "what is in the directory"
  local dir
  for dir in /etc/nginx/conf.d /etc/nginx/conf.d/keys/tls /run/secrets /var/run/secrets/kubernetes.io/serviceaccount; do
    ! k exec mounted -- touch "$dir/x" 2>/dev/null || fail "$dir can be written"
    same tmpfs "$(k exec mounted -- stat -f -c %T "$dir")" "the file system of $dir"
  done
  same hunter2 "$(k exec mounted -- cat /etc/nginx/conf.d/keys/tls/id)" "the Secret inside the ConfigMap"
  k exec mounted -- test -s /var/run/secrets/kubernetes.io/serviceaccount/token || fail "there is no token"
  k exec mounted -- touch /etc/nginx/conf.d/work/x || fail "the emptyDir inside the ConfigMap cannot be written"
  k patch configmap site -p '{"data":{"ours.conf":null,"new.conf":"# new"}}' >/dev/null
  eventually 90 sh -c '[ "$(kubectl -n "$NS" exec mounted -- ls /etc/nginx/conf.d | xargs)" = "keys new.conf work" ]'
}

# A copy that kubectl vxlet fork makes has the files of its own pod, where its source has mounted those of its own.
case_files_of_a_fork() {
  command -v kubectl-vxlet >/dev/null || skip "kubectl-vxlet is not on the PATH"
  k create configmap both --from-literal=v=one >/dev/null
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: origin}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: $BUSYBOX
    command: [sleep, infinity]
    volumeMounts: [{name: about, mountPath: /about}, {name: both, mountPath: /both}]
  volumes: [{name: about, downwardAPI: {items: [{path: name, fieldRef: {fieldPath: metadata.name}}]}}, {name: both, configMap: {name: both}}]
YAML
  ready origin
  kubectl vxlet fork -n "$NS" pod/origin --name copied --wait >/dev/null
  same origin "$(k exec origin -- cat /about/name)" "the name in the source's file"
  same copied "$(k exec copied -- cat /about/name)" "the name in the copy's file"
  same one "$(k exec copied -- cat /both/v)" "the ConfigMap in the copy"
  same copied "$(k exec copied -- printenv HOSTNAME)" "HOSTNAME of an exec in the copy"
  local token=/var/run/secrets/kubernetes.io/serviceaccount/token
  k exec copied -- test -s $token || fail "the copy has no token"
  [ "$(k exec origin -- cat $token | sha256sum)" != "$(k exec copied -- cat $token | sha256sum)" ] || fail "the copy has its source's token"
  ! k exec copied -- touch /both/x 2>/dev/null || fail "the volume of the copy can be written"
  k patch configmap both -p '{"data":{"v":"two"}}' >/dev/null
  eventually 90 sh -c '[ "$(kubectl -n "$NS" exec copied -- cat /both/v)" = two ]'
}

# The files that the agent writes itself are the pod's when it has a volume there.
case_own_names() {
  k create configmap names --from-literal=hosts='10.9.8.7 elsewhere' --from-literal=resolv='nameserver 9.9.9.9' >/dev/null
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: names}
spec:
  terminationGracePeriodSeconds: 1
  volumes: [{name: names, configMap: {name: names}}]
  containers:
  - name: main
    image: $BUSYBOX
    command: [sleep, infinity]
    volumeMounts: [{name: names, mountPath: /etc/hosts, subPath: hosts}, {name: names, mountPath: /etc/resolv.conf, subPath: resolv}]
YAML
  ready names
  same '10.9.8.7 elsewhere' "$(k exec names -- cat /etc/hosts)" "its own /etc/hosts"
  same 'nameserver 9.9.9.9' "$(k exec names -- cat /etc/resolv.conf)" "its own /etc/resolv.conf"
  same names "$(k exec names -- cat /etc/hostname)" "the /etc/hostname that it leaves to vxlet"
}

# What files there are follows the objects: one that is optional comes later and goes, and keys come and go. Two
# containers see it, and neither is started again.
case_files_come_and_go() {
  k create configmap must --from-literal=old=1 --from-literal=stays=2 >/dev/null
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: follows}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: $BUSYBOX
    command: [sleep, infinity]
    volumeMounts: [{name: must, mountPath: /must}, {name: may, mountPath: /may}]
  - name: other
    image: $BUSYBOX
    command: [sleep, infinity]
    volumeMounts: [{name: must, mountPath: /etc/must}, {name: may, mountPath: /etc/may}]
  volumes:
  - {name: must, configMap: {name: must}}
  - name: may
    projected: {sources: [{configMap: {name: later, optional: true}}, {secret: {name: hidden, optional: true}}]}
YAML
  ready follows
  shows_files must "old=1 stays=2"
  shows_files may ""
  k create configmap later --from-literal=a=1 >/dev/null
  k create secret generic hidden --from-literal=b=2 >/dev/null
  k patch configmap must -p '{"data":{"old":null,"new":"3"}}' >/dev/null
  shows_files may "a=1 b=2"
  shows_files must "new=3 stays=2"
  k delete configmap later >/dev/null
  shows_files may "b=2"
  same "0 0" "$(of follows '{.status.containerStatuses[*].restartCount}')" "the restarts"
}

# shows_files VOLUME "KEY=VALUE ...": both containers of the pod follows have these files in it, and no others.
shows_files() {
  local container dir
  for container in main:/ other:/etc/; do
    dir=${container#*:}$1
    eventually 90 files_are "${container%%:*}" "$dir" "$2"
  done
}
files_are() {
  local got
  got=$(k exec follows -c "$1" -- sh -c 'cd "$1" && for f in *; do [ -f "$f" ] && echo "$f=$(cat "$f")"; done; true' sh "$2") && [ "$(echo $got)" = "$3" ]
}

# A working directory that the image does not have, and one inside a volume.
case_workdir() {
  local dir
  for dir in none/such volume/app; do
    k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: in-${dir%%/*}}
spec:
  nodeName: $NODE
  terminationGracePeriodSeconds: 1
  volumes: [{name: v, emptyDir: {medium: Memory}}]
  containers:
    - name: main
      image: $BUSYBOX
      workingDir: /$dir
      command: [sh, -c, "echo in > file; pwd; exec sleep infinity"]
      volumeMounts: [{name: v, mountPath: /volume}]
YAML
  done
  for dir in none/such volume/app; do
    ready "in-${dir%%/*}"
    k logs "in-${dir%%/*}" | has "^/$dir\$" || fail "the command is not in /$dir: $(k logs "in-${dir%%/*}")"
    k exec "in-${dir%%/*}" -- cat file | has '^in$' || fail "exec does not see the file in /$dir"
  done
}

# Volumes where virtax's init mounts memory by itself, for a user that is not root.
case_scratch_volumes() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: scratch}
spec:
  nodeName: $NODE
  terminationGracePeriodSeconds: 1
  securityContext: {runAsUser: 1000, runAsNonRoot: true}
  volumes: [{name: tmp, emptyDir: {}}, {name: run, emptyDir: {}}]
  containers:
    - name: main
      image: $BUSYBOX
      command: [sh, -c, "echo a > /tmp/a && echo b > /run/b && exec sleep infinity"]
      volumeMounts: [{name: tmp, mountPath: /tmp}, {name: run, mountPath: /run}]
YAML
  ready scratch
  k exec scratch -- cat /tmp/a /run/b >/dev/null || fail "a file is not there"
  k exec scratch -- df /tmp | has '^/dev/' || fail "/tmp is not on the disk: $(k exec scratch -- df /tmp)"
}

# The image of a volume is not the container's: it has files that busybox does not have.
case_image_volume() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: image-volume}
spec:
  nodeName: $NODE
  terminationGracePeriodSeconds: 1
  volumes: [{name: files, image: {reference: "$NGINX", pullPolicy: Always}}]
  containers:
    - name: main
      image: $BUSYBOX
      command: [sleep, infinity]
      volumeMounts: [{name: files, mountPath: /volume}, {name: files, mountPath: /part, subPath: etc/nginx}]
YAML
  ready image-volume
  k exec image-volume -- cat /volume/etc/os-release | has "Alpine Linux" || fail "the volume does not have the files of its image"
  ! k exec image-volume -- test -e /etc/nginx || fail "the container has the files of the volume's image as its own"
  same "$(k exec image-volume -- md5sum /volume/etc/nginx/nginx.conf | cut -d' ' -f1)" "$(k exec image-volume -- md5sum /part/nginx.conf | cut -d' ' -f1)" "the file by subPath"
  ! k exec image-volume -- touch /volume/new 2>/dev/null || fail "the volume can be written"
  ! k exec image-volume -- touch /part/new 2>/dev/null || fail "the part of the volume can be written"
}

case_missing_secret() {
  sleeper lacks "    env: [{name: P, valueFrom: {secretKeyRef: {name: later, key: p}}}]"
  eventually 30 sh -c '[ "$(kubectl -n "$NS" get pod lacks -o "jsonpath={.status.containerStatuses[0].state.waiting.reason}")" = CreateContainerConfigError ]'
  eventually 10 has_event Pod/lacks MandatorySecretNotFound
  k create secret generic later --from-literal=p=here >/dev/null
  ready lacks
  same here "$(k exec lacks -- sh -c 'echo $P')" "the variable"
}

# once NAME POLICY COMMAND: a pod whose command ends.
once() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  restartPolicy: $2
  terminationGracePeriodSeconds: 1
  containers:
  - name: main
    image: $BUSYBOX
    command: [sh, -c, '$3']
    volumeMounts: [{name: kept, mountPath: /kept}]
  volumes: [{name: kept, emptyDir: {}}]
YAML
}

is_phase() { [ "$(of "$1" '{.status.phase}')" = "$2" ]; }

case_restart_never() {
  once ends Never 'echo bye; exit 3'
  eventually 60 is_phase ends Failed
  same 3 "$(of ends '{.status.containerStatuses[0].state.terminated.exitCode}')" "the exit code"
  same bye "$(k logs ends)" "the log of a pod that has ended"
  once word Never 'printf no-newline; printf last-word >/dev/termination-log; exit 1'
  eventually 60 is_phase word Failed
  same no-newline "$(k logs word)" "a log without a newline at its end"
  same last-word "$(of word '{.status.containerStatuses[0].state.terminated.message}')" "the termination message"
  once works Never 'exit 0'
  eventually 60 is_phase works Succeeded
}

case_restart_on_failure() {
  once again OnFailure '[ -e /kept/x ] && exit 0; touch /kept/x; exit 1'
  eventually 90 is_phase again Succeeded
  same 1 "$(of again '{.status.containerStatuses[0].restartCount}')" "the restarts"
}

case_restart_always() {
  once crashes Always 'sleep 1; exit 1'
  eventually 90 sh -c '[ "$(kubectl -n "$NS" get pod crashes -o "jsonpath={.status.containerStatuses[0].restartCount}")" -ge 2 ]'
  eventually 60 sh -c '[ "$(kubectl -n "$NS" get pod crashes -o "jsonpath={.status.containerStatuses[0].state.waiting.reason}")" = CrashLoopBackOff ]'
}

case_grace() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: polite}
spec:
  terminationGracePeriodSeconds: 60
  containers:
  - {name: main, image: $BUSYBOX, command: [sh, -c, 'trap "sleep 3; exit 0" TERM; while :; do sleep 0.2; done']}
---
apiVersion: v1
kind: Pod
metadata: {name: deaf}
spec:
  terminationGracePeriodSeconds: 5
  containers:
  - {name: main, image: $BUSYBOX, command: [sh, -c, 'trap "" TERM; while :; do sleep 0.2; done']}
YAML
  ready polite
  ready deaf
  local began=$SECONDS took
  k delete pod polite >/dev/null
  took=$((SECONDS - began))
  { [ $took -ge 3 ] && [ $took -lt 20 ]; } || fail "a pod that stops in 3 s was gone after $took s, with a grace of 60 s"
  began=$SECONDS
  k delete pod deaf >/dev/null
  took=$((SECONDS - began))
  { [ $took -ge 5 ] && [ $took -lt 20 ]; } || fail "a pod that does not stop was gone after $took s, with a grace of 5 s"
}

case_liveness() {
  sleeper alive "    livenessProbe: {exec: {command: [test, '!', -e, /tmp/dead]}, periodSeconds: 1, failureThreshold: 2}"
  ready alive
  k exec alive -- touch /tmp/dead || true
  eventually 60 sh -c '[ "$(kubectl -n "$NS" get pod alive -o "jsonpath={.status.containerStatuses[0].restartCount}")" -ge 1 ]'
  eventually 10 has_event Pod/alive Unhealthy
}

case_resources() {
  sleeper sized "    resources: {requests: {cpu: 100m}, limits: {cpu: '2', memory: 768Mi}}" # a server of two has less than two to give
  ready sized
  same 2 "$(k exec sized -- nproc)" "the processors"
  local kib
  kib=$(k exec sized -- awk '/MemTotal/{print $2}' /proc/meminfo)
  { [ "$kib" -gt $((600 * 1024)) ] && [ "$kib" -le $((768 * 1024)) ]; } || fail "it has $kib KiB of memory, and asked for 768 MiB"
}

sees_memory() { local kib; kib=$(k exec "$1" -- awk '/MemTotal/{print $2}' /proc/meminfo) && [ "$kib" -gt $(($2 * 1024)) ]; }

case_resize() {
  sleeper grows "    resources: {limits: {cpu: '1', memory: 384Mi}}
    resizePolicy: [{resourceName: cpu, restartPolicy: NotRequired}, {resourceName: memory, restartPolicy: NotRequired}]"
  ready grows
  local boot
  boot=$(k exec grows -- cat /proc/sys/kernel/random/boot_id)
  k patch pod grows --subresource resize --patch '{"spec":{"containers":[{"name":"main","resources":{"limits":{"cpu":"2","memory":"640Mi"},"requests":{"cpu":"2","memory":"640Mi"}}}]}}' >/dev/null
  eventually 60 sees_memory grows 500
  eventually 30 sh -c '[ "$(kubectl -n "$NS" exec grows -- nproc)" = 2 ]'
  eventually 30 sh -c '[ "$(kubectl -n "$NS" get pod grows -o "jsonpath={.status.containerStatuses[0].resources.limits.memory}")" = 640Mi ]'
  same "$boot" "$(k exec grows -- cat /proc/sys/kernel/random/boot_id)" "the boot after the pod has grown"
  same 0 "$(of grows '{.status.containerStatuses[0].restartCount}')" "the restarts"
  k patch pod grows --subresource resize --patch '{"spec":{"containers":[{"name":"main","resources":{"limits":{"memory":"384Mi"},"requests":{"memory":"384Mi"}}}]}}' >/dev/null
  eventually 30 sh -c 'kubectl -n "$NS" get pod grows -o json | jq -e ".status.conditions[] | select(.type == \"PodResizePending\" and .reason == \"Infeasible\")" >/dev/null'
}

case_previous_log() {
  once before Always 'if [ -e /kept/x ]; then echo second; exec sleep infinity; fi; touch /kept/x; echo first; exit 4'
  eventually 60 sh -c '[ "$(kubectl -n "$NS" get pod before -o "jsonpath={.status.containerStatuses[0].restartCount}")" = 1 ]'
  ready before
  same first "$(k logs before --previous)" "the log of the run before"
}

case_job() {
  k create job sum --image="$BUSYBOX" -- sh -c 'echo $((6*7))' >/dev/null
  k wait --for=condition=Complete job/sum --timeout=90s >/dev/null || fail "the job does not end"
  same 42 "$(k logs job/sum)" "what it wrote"
}

case_statefulset() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Service
metadata: {name: peers}
spec: {clusterIP: None, selector: {app: peer}, ports: [{port: 80}]}
---
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: peer}
spec:
  serviceName: peers
  replicas: 2
  selector: {matchLabels: {app: peer}}
  template:
    metadata: {labels: {app: peer}}
    spec:
      terminationGracePeriodSeconds: 1
      containers: [{name: main, image: $NGINX}]
YAML
  k rollout status statefulset/peer --timeout=120s >/dev/null || fail "it is not rolled out"
  local first
  first=$(of peer-0 '{.metadata.uid}')
  same peer-0 "$(k exec peer-0 -- hostname)" "the host name"
  k delete pod peer-0 >/dev/null
  k rollout status statefulset/peer --timeout=120s >/dev/null || fail "peer-0 does not come back"
  [ "$first" != "$(of peer-0 '{.metadata.uid}')" ] || fail "peer-0 is the same pod"
  k exec peer-1 -- curl -sf -m 5 http://peer-0.peers/ | has nginx || fail "peer-1 does not reach peer-0 by its name"
}

# What vxlet cannot run is refused with a reason, and not run in another way.
case_refusal_told() {
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: host}
spec:
  hostNetwork: true
  nodeName: $NODE
  containers: [{name: main, image: $BUSYBOX, command: [sleep, infinity]}]
YAML
  eventually 20 has_event Pod/host UnsupportedPodSpec
}

case_private_image() {
  [ -n "${PRIVATE_IMAGE:-}" ] || skip "PRIVATE_IMAGE and PULL_CONFIG (a docker config.json) are not set"
  k create secret generic pull --type=kubernetes.io/dockerconfigjson --from-file=.dockerconfigjson="$PULL_CONFIG" >/dev/null
  k run private --image="$PRIVATE_IMAGE" --restart=Never --overrides='{"spec":{"imagePullSecrets":[{"name":"pull"}]}}' >/dev/null
  eventually 120 sh -c '[ -n "$(kubectl -n "$NS" get pod private -o "jsonpath={.status.containerStatuses[0].imageID}")" ]'
}

EACH_ALONE=1 # no case needs the pods of another
suite logs exec exec_tty copy port_forward variables files files_mounted files_of_a_fork own_names files_come_and_go workdir scratch_volumes image_volume missing_secret restart_never restart_on_failure restart_always previous_log \
  grace liveness resources resize job statefulset refusal_told private_image
