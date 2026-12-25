#!/usr/bin/env bash
# The commands of the scene, typed as a person would. Needs pod.yaml, two workers, and bin/ on the PATH.
say() { printf '\e[1;32m$\e[0m '; for ((i = 0; i < ${#1}; i++)); do printf %s "${1:i:1}"; sleep 0.03; done; echo; eval "$1"; sleep "${2:-2}"; echo; }
on=$(kubectl vxlet status -o json | jq -r '.nodes[].pods[] | select(.name == "web-0") | .worker')
to=$(vx node list --json | jq -r --arg on "$on" '[.members[] | select(.kind == "worker" and .name != $on) | .name][0]')
sleep 2
say "kubectl get pod web-0 -o wide" 2
say "kubectl vxlet status | grep -E 'WORKER|web-0'" 2
say "kubectl vxlet move pod/web-0 --to $to" 3
say "kubectl vxlet status | grep -E 'PHASE|web-0' | head -2" 2
say "kubectl get pod web-0 -o wide" 3
