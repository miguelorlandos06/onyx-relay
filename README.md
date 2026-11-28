# onyx-relay — servidor y cliente del relay de OnyxVPN

Relay de túnel TCP/UDP sobre almacenamiento de objetos S3, escrito en Go 1.22
usando **solo la biblioteca estándar** (sin dependencias externas). Pensado para
ejecutarse en GitHub Actions como punto de salida (egress) de
**OnyxVPN** (la APK para Android) y de **onyx-client** (el cliente de
escritorio incluido aquí).

> **Versión 3 (OnyxVPN v2.0).** Reestructurado para máxima velocidad sobre un
> bucket **sin límites** (`https://s3.todus.cu/public/onyx/vpn`):
> - **Coalescing de lecturas TCP** (lo más importante): el servidor acumula
>   lecturas del socket hasta llenar el CHUNK (4 MiB) o una ventana idle de
>   50 ms antes de publicar un objeto. Antes, cada `Read()` generaba un PUT de
>   ~64-256 KB → con RTT alto el throughput se derrumbaba. Medido con el
>   benchmark: **3,6× de bajada** frente al perfil antiguo.
> - **Perfil «E-onyx-4m-w16»** elegido por benchmark entre 6 perfiles
>   (ver `tests/bench.py`), sincronizado con la APK (mismos WINDOW/ACK/UDP).
> - **Cliente de escritorio** `onyx-client`: SOCKS5 local que habla el mismo
>   protocolo binario que la APK (frames TDV2, lotes TDU2, sobres TDS3).
> - Tests de integración cliente↔servidor (mock S3) + benchmark de perfiles.

## Arquitectura

```
APK OnyxVPN / onyx-client ──(HTTP PUT/GET/DELETE anónimo)──> Bucket S3
                                              ▲  (https://s3.todus.cu/public/onyx/vpn)
                                              │ sondeo (poll)
                                              │
                                          relay (este repo)
                                              │
                                              ▼ net.Dial TCP/UDP
                                         Destino final
```

- **Transporte encubierto**: todo se ve como peticiones anónimas al bucket con
  `User-Agent: curl/8.23.0` (configurable vía `USER_AGENT`).
- **Protocolo**: frames `TDV2` (TCP), lotes `TDU2` (UDP), sobres `TDS2`
  (legacy HMAC) y `TDS3` (HMAC + AES-GCM cifrado, default).
- **Store-and-forward**: no hay conexión directa cliente↔relay; la
  coordinación es por convención de llaves `_v2_*` en el bucket.

## Estructura

```
cmd/
├── relay/          # servidor (egress): worker + sesiones TCP/UDP
└── onyx-client/    # cliente de escritorio: SOCKS5 127.0.0.1:1080 → relay
internal/relay/
├── config.go       # Settings (perfil Onyx v2.0) + carga .env/entorno
├── protocol.go     # frames TDV2, lotes TDU2, llaves _v2_*
├── store.go        # cliente HTTP del bucket, sobres TDS2/TDS3, métricas
├── crypto.go       # derivación AES-256 + AES-GCM
├── server.go       # worker, sesiones TCP (coalescing) y UDP
├── client.go       # sesiones del cliente (gemelo de SocksServer.kt de la APK)
├── allowlist.go    # filtro de destinos (anti open-proxy)
├── logger.go       # log/slog JSON a stdout
├── shutdown.go      # SIGTERM/SIGINT → context cancel
└── *_test.go       # protocolo, cripto, allowlist + integración E2E
tests/
├── mocks3/         # bucket S3 en memoria con latencia configurable
├── bench.py        # benchmark de perfiles de velocidad (el que eligió «E»)
└── live_test.sh    # test end-to-end contra el bucket REAL
```

## Cliente de escritorio (`onyx-client`)

```bash
go build -o onyx-client ./cmd/onyx-client
export PROXY_SHARED_SECRET=<mismo hex de la APK>
./onyx-client -listen 127.0.0.1:1080 -bucket https://s3.todus.cu/public/onyx/vpn

# en otra terminal:
curl --socks5 127.0.0.1:1080 https://api.github.com/zen
```

Soporta CONNECT (TCP) y UDP ASSOCIATE. Las variables de tuning
(`POLL_INTERVAL`, `CHUNK_SIZE`, …) son las mismas del servidor; usa el mismo
perfil E para velocidad máxima.

## Configuración

Copia `.env.example` a `.env` y rellena, o define variables de entorno. El
**secreto debe ser el mismo** que usa la APK (Ajustes → «Conexión y
seguridad»; la APK v2.0 trae el default ya sincronizado).

| Variable | Default | Descripción |
| --- | --- | --- |
| `PROXY_SHARED_SECRET` | (obligatorio) | Secreto HMAC + AES en hex, mínimo 32 bytes. `openssl rand -hex 32` |
| `TODUS_BASE_URL` | `https://s3.todus.cu/public/onyx/vpn` | URL del bucket/prefijo |
| `ENCRYPTION_ENABLED` | `true` | Sobres TDS3 (cifrados). `false` = TDS2 legacy |
| `ALLOWLIST` | (vacío) | Reglas `host:port` separadas por coma |
| `POLL_INTERVAL` | `0.05` | Sondeo de datos c2s (50 ms) |
| `CHUNK_SIZE` | `4194304` | Tamaño máx de frame s2c (4 MiB) |
| `WINDOW_SIZE` | `16` | Frames en vuelo (64 MiB máx) |
| `ACK_EVERY` | `8` | ACK cada N frames |
| `TCP_COALESCE_MS` | `50` | Ventana de coalescing de lecturas TCP |
| `QUEUE_POLL_INTERVAL` | `0.1` | Sondeo de la cola de sesiones |
| `UDP_POLL_INTERVAL` | `0.05` | Sondeo UDP |
| `SESSION_MAX_DURATION` | `14400` | Máx por sesión (< límite 6 h del job) |

## Desarrollo local

```bash
make vet          # go vet
make test         # go test (incluye integración cliente↔servidor con mock S3)
make race         # go test -race
make build        # genera ./relay
make build-client # genera ./onyx-client
make bench        # benchmark de perfiles (tests/bench.py)
make live         # test E2E contra el bucket real (requiere .env)
```

Requisitos: Go 1.22+.

## Benchmark de configuraciones (tests/bench.py)

Mide bajada/subida/TTFB de cada perfil con el mock S3 (RTT configurable,
default 300 ms). Resultados con 8 MiB de bajada (mejor de 2):

| Perfil | Bajada | TTFB | Nota |
| --- | --- | --- | --- |
| A-estable-v1 | 0.41 MiB/s | 6.3 s | perfil antiguo de la APK v1 |
| B-onyx-2m-w32 | 1.26 MiB/s | 4.1 s | 2 MiB / ventana 32 |
| C-onyx-2m-w64 | 1.06 MiB/s | 3.8 s | poll 20 ms no ayudó |
| D-onyx-4m-w32 | 1.65 MiB/s | 4.6 s | |
| **E-onyx-4m-w16** | **1.49 MiB/s** | **3.8 s** | **← perfil elegido (default)** |
| F-onyx-8m-w8 | 1.88 MiB/s | 4.8 s | el más rápido, más memoria por objeto |

`E` gana en equilibrio (mejor TTFB, 64 MiB máx en vuelo, objetos de 4 MiB
validados contra el bucket real). Para cargas puristas de bajada se puede
usar `F` vía entorno (`CHUNK_SIZE=8388608 WINDOW_SIZE=8`).

## Despliegue en GitHub Actions

Dos workflows:

- `.github/workflows/ci.yml` — CI: gofmt, `go vet`, `go test -race` (incluida
  la integración E2E), builds y un benchmark informativo.
- `.github/workflows/relay.yml` — Ejecuta el relay en cada push/manual y se
  auto-relanza con `gh` (cron cada ~5 h 30 min dentro del límite de 6 h/job).
  Requiere el **secret** `GH_PAT` (un PAT con scope `workflow`) para poder
  cancelarse y relanzarse a sí mismo.

### Puesta a punto (una vez)

1. **Crea los secrets del repo** (Settings → Secrets and variables → Actions):
   - `PROXY_SHARED_SECRET` — el mismo hex de la APK.
   - `TODUS_BASE_URL` — `https://s3.todus.cu/public/onyx/vpn` (opcional).
   - `ALLOWLIST` — recomendado: ej. `1.1.1.1:53,*.mi-dominio.com:443`.
   - `GH_PAT` — PAT con scope `workflow` (para el auto-relanzamiento).
2. **Lanza el workflow** manualmente: Actions → "relay-server" → Run workflow.
3. **Monitoriza**: el heartbeat imprime `active_sessions`, `gets`, `puts`
   cada 60 s.

### Notas operativas

- **Límite 6 h/job**: el workflow usa `timeout 16200` (4 h 30) y se relanza.
- **IP de egress variable**: cada runner tiene IP distinta.
- **Cancelación por inactividad**: el heartbeat (60 s) la evita.
- **Términos de servicio**: revisa los [GitHub Acceptable Use Policies]. En
  repos públicos los minutos de Actions son gratis.

## Modelo de seguridad

- **Autenticación**: HMAC-SHA256 (32+ bytes, comparación en tiempo constante,
  binding de la llave al MAC).
- **Cifrado**: AES-256-GCM con clave derivada vía HMAC-SHA256; el bucket solo
  ve ciphertext autenticado.
- **Allowlist**: opcional, evita open-proxy si el secreto se filtra.
- **TLS**: verificado por defecto.

## Sincronización con la APK OnyxVPN

La APK (v2.0) trae por defecto el mismo perfil: `WINDOW_SIZE=16`,
`ACK_EVERY=8`, UDP idéntico, mismo secreto (hardcodeado, rotado en v2.0), y
mismo bucket. En la APK, Ajustes → «Conexión y seguridad» muestra el «hex
efectivo» para copiar a `PROXY_SHARED_SECRET` si se cambia la clave.

## Licencia

Código del usuario.
