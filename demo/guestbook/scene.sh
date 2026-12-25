#!/usr/bin/env bash
# The commands of the scene, typed as a person would. Needs bin/ and vx on the PATH, and port 8080 free on this computer.
say() { printf '\e[1;32m$\e[0m '; for ((i = 0; i < ${#1}; i++)); do printf %s "${1:i:1}"; sleep 0.03; done; echo; eval "$1"; sleep "${2:-2}"; echo; }
trap 'kill $(jobs -p) 2>/dev/null' EXIT
page="http://localhost:8080/guestbook.php?key=messages&cmd"
sleep 1
say "kubectl apply -f demo/guestbook/guestbook-all-in-one.yaml" 1
say "kubectl wait --for=condition=Available deployment --all --timeout=300s" 1
say "kubectl get pods -o wide | cut -c1-76" 3
say "vx machine list --label vxlet.dev/namespace=default" 3
say "uname -r; kubectl exec deploy/frontend -- uname -r   # this server's kernel, and the pod's own" 3
kubectl port-forward service/frontend 8080:80 >/dev/null &
until curl -s -o /dev/null localhost:8080; do sleep 0.2; done
say "curl -s '$page=set&value=hello-from-a-VM'; echo; curl -s '$page=get'; echo" 3
say "kubectl logs deploy/redis-leader --tail=2" 3
