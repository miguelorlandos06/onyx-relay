#!/bin/bash
# Verificación E2E contra el relay DESPLEGADO en GitHub Actions:
# onyx-client (aquí) → bucket real → relay (runner de GH) → Internet.
set -u
B=/tmp/onyx-bench
SECRET=$(cat /home/z/my-project/onyx/.onyx_secret | tr -d '\n')

export PROXY_SHARED_SECRET="$SECRET"
export TODUS_BASE_URL=https://s3.todus.cu/public/onyx/vpn
export TODUS_VERIFY_TLS=true
export ENCRYPTION_ENABLED=true
export TODUS_DELETE_AFTER_READ=true
export LOG_LEVEL=info

POLL_INTERVAL=0.1 CHUNK_SIZE=1048576 WINDOW_SIZE=16 ACK_EVERY=8 \
  QUEUE_POLL_INTERVAL=0.25 TCP_COALESCE_MS=50 \
  $B/onyx-client -listen 127.0.0.1:18100 > /tmp/deploy_client.log 2>&1 &
CLIENT=$!
sleep 1

echo "== Sesión 1: generate_204 (Cloudflare) a través del relay de GitHub Actions =="
curl -s -o /dev/null -w "  HTTP %{http_code} en %{time_total}s\n" \
  --socks5-hostname 127.0.0.1:18100 --max-time 180 \
  "https://cp.cloudflare.com/generate_204"

echo "== Sesión 2: descarga 1 MiB (Cloudflare speed) =="
curl -s -o /dev/null -w "  %{size_download} bytes en %{time_total}s = %{speed_download} B/s\n" \
  --socks5-hostname 127.0.0.1:18100 --max-time 240 \
  "https://speed.cloudflare.com/__down?bytes=1048576"

kill $CLIENT 2>/dev/null
wait 2>/dev/null
echo "== Log del cliente =="
tail -5 /tmp/deploy_client.log
