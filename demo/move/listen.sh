#!/usr/bin/env bash
# Keeps one connection to the pod open, and shows what comes.
exec kubectl exec client -- sh -c 'nc web 9000 | while read -r line; do printf "\r one open connection: %s " "$line"; done; echo "it was closed"'
