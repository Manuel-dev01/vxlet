#!/usr/bin/env bash
# Sends a request to the Service about every 50 ms, each on a connection of its own, and counts those that fail.
exec kubectl exec client -- sh -c 'n=0 bad=0; while :; do wget -T 2 -qO- http://web/ >/dev/null 2>&1 || bad=$((bad+1)); n=$((n+1)); printf "\r requests %d   failed %d " $n $bad; sleep 0.05; done'
