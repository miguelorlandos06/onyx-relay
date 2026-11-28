#!/bin/bash
# Test en vivo contra el bucket REAL (s3.todus.cu/public/onyx/vpn):
# relay + onyx-client corriendo aquí, origen externo rápido (Cloudflare).
# Valida: sesion TCP completa, throughput real con el perfil E (4 MiB / w16).
set -u
B=/tmp/onyx-bench

# Cargar el secreto real de la app (mismo que RelaySettings.DEFAULT_SECRET_HEX).
SECRET=$(python3 -c "
import re
src = open('/home/z/my-project/onyx/todus-relay-vpn-flutter/android/app/src/main/java/cu/todus/relayvpn/RelaySettings.kt').read()
m = re.search(r'DEFAULT_SECRET_HEX = \"([0-9a-f]{64})\"', src)
print(m.group(1))
")

export PROXY_SHARED_SECRET="$SECRET"
export TODUS_BASE_URL=https://s3.todus.cu/public/onyx/vpn
export TODUS_VERIFY_TLS=true
export ENCRYPTION_ENABLED=true
export TODUS_DELETE_AFTER_READ=true
export MAX_SESSIONS=64
export HTTP_RETRIES=4
export LOG_LEVEL=info

POLL_INTERVAL=0.05 CHUNK_SIZE=4194304 WINDOW_SIZE=16 ACK_EVERY=8 \
  QUEUE_POLL_INTERVAL=0.1 TCP_COALESCE_MS=50 \
  $B/relay > /tmp/live_relay.log 2>&1 &
RELAY=$!
sleep 1

POLL_INTERVAL=0.1 CHUNK_SIZE=1048576 WINDOW_SIZE=16 ACK_EVERY=8 \
  QUEUE_POLL_INTERVAL=0.25 TCP_COALESCE_MS=50 \
  $B/onyx-client -listen 127.0.0.1:18095 -v > /tmp/live_client.log 2>&1 &
CLIENT=$!
sleep 1

echo "== Test 1: sesión pequeña (latencia real end-to-end) =="
curl -s -o /dev/null -w "  https://cp.cloudflare.com/generate_204 → HTTP %{http_code} en %{time_total}s\n" \
  --socks5-hostname 127.0.0.1:18095 --max-time 120 \
  "https://cp.cloudflare.com/generate_204"

echo "== Test 2: bajada 4 MiB (Cloudflare) =="
for i in 1 2; do
  curl -s -o /dev/null -w "  intento $i: %{size_download} bytes en %{time_total}s = %{speed_download} B/s\n" \
    --socks5-hostname 127.0.0.1:18095 --max-time 300 \
    "https://speed.cloudflare.com/__down?bytes=4194304"
done

echo "== Test 3: bajada 16 MiB (Cloudflare) =="
curl -s -o /dev/null -w "  16 MiB: %{size_download} bytes en %{time_total}s = %{speed_download} B/s\n" \
  --socks5-hostname 127.0.0.1:18095 --max-time 600 \
  "https://speed.cloudflare.com/__down?bytes=16777216"

echo "== Test 4: sesión TLS real (API JSON) =="
curl -s -o /dev/null -w "  https://api.github.com/zen → HTTP %{http_code} en %{time_total}s\n" \
  --socks5-hostname 127.0.0.1:18095 --max-time 120 \
  "https://api.github.com/zen"

kill $RELAY $CLIENT 2>/dev/null
wait 2>/dev/null

echo "== Limpieza del bucket (objetos de control) =="
echo "objetos _v2_* residuales (máx 20):"
curl -s "https://s3.todus.cu/public/onyx/vpn/" 2>/dev/null | head -c 400 | grep -o "_v2_[a-z_0-9]*" | head -20 || echo "  (el bucket no lista; los objetos de sesión se borran con DELETE)"

echo "== LOGS (últimas líneas) =="
echo "--- relay:"; tail -4 /tmp/live_relay.log
echo "--- client:"; tail -4 /tmp/live_client.log
