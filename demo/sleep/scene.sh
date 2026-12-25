#!/usr/bin/env bash
# The commands of the scene, typed as a person would. Needs deploy.yaml, ../scale/client.yaml, and bin/ on the PATH.
say() { printf '\e[1;32m$\e[0m '; for ((i = 0; i < ${#1}; i++)); do printf %s "${1:i:1}"; sleep 0.03; done; echo; eval "$1"; sleep "${2:-2}"; echo; }
ask="kubectl exec client -- sh -c 'time wget -qO- http://nap/' 2>&1 | grep -E 'started|real' | sort -r"
sleep 1
say "$ask" 2
# vxlet writes what the status shows every ten seconds.
say "until kubectl vxlet status | grep 'nap-.*hibernated'; do sleep 1; done" 3
say "$ask" 3
