#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p tmp
if [[ ! -f tmp/s3.env ]]; then
    (umask 077; python3 -c 'from secrets import token_hex; print("RUSTFS_ACCESS_KEY="+token_hex(10)); print("RUSTFS_SECRET_KEY="+token_hex(20))' > tmp/s3.env)
fi
name=itmo-j3312-lakehouse-rustfs
if docker container inspect "$name" >/dev/null 2>&1; then
    docker start "$name"
else
    docker run -d --name "$name" -p 127.0.0.1:19060:9000 --env-file tmp/s3.env \
        -e 'RUSTFS_VOLUMES=/data/disk{1...4}' -e RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true \
        -e RUSTFS_STORAGE_CLASS_STANDARD=EC:2 -v itmo-j3312-lakehouse:/data \
        rustfs/rustfs:1.0.3
fi
for attempt in {1..30}; do
    if curl -sSf http://127.0.0.1:19060/health -o /dev/null 2>/dev/null; then
        docker ps --filter "name=$name" --format '{{.Names}} {{.Image}} {{.Status}} {{.Ports}}'
        exit 0
    fi
    sleep 1
done
docker logs --tail 20 "$name"
exit 1
