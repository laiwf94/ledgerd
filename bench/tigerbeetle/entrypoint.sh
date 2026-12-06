#!/bin/sh
# Formats a one-replica cluster 0 on first start, then serves it on port
# 3000. Arguments are passed to tigerbeetle start.
set -eu
file=/data/0_0.tigerbeetle
if [ ! -e "$file" ]; then
	tigerbeetle format --cluster=0 --replica=0 --replica-count=1 "$file"
fi
exec tigerbeetle start --addresses=0.0.0.0:3000 "$@" "$file"
