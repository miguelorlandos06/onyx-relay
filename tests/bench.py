#!/usr/bin/env python3
"""
Benchmark de configuraciones del relay Onyx (cliente + servidor contra un
mock S3 con latencia configurable).

Mide, para cada perfil de velocidad:
  - Throughput de BAJADA (s2c): descarga de 16 MiB vía SOCKS5 del onyx-client.
  - Throughput de SUBIDA (c2s): POST de 4 MiB al origen vía SOCKS5.
  - Latencia: tiempo total de una descarga de 1 KiB (TTFB aprox.).

Uso:
    python3 bench.py [--latency 40] [--size-mib 16] [--runs 3]

El ganador es el perfil con mayor throughput de bajada; se imprime una tabla
final y la recomendación de variables para el .env / la APK.
"""

import argparse
import json
import os
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GO = shutil.which("go") or os.environ.get("GO", "go")

# ────────────────────────────────────────────────────────────────────────────
# Perfiles: (relay_env, client_env) — POLL del relay sondea c2s; POLL del
# cliente sondea s2c. CHUNK del relay = frames s2c; CHUNK del cliente = c2s.
# ────────────────────────────────────────────────────────────────────────────

PROFILES = {
    "A-estable-v1": (
        {  # como la APK v1 (conservadora para rate limits)
            "POLL_INTERVAL": "1.0", "CHUNK_SIZE": "524288",
            "WINDOW_SIZE": "16", "ACK_EVERY": "4",
            "QUEUE_POLL_INTERVAL": "0.5",
        },
        {
            "POLL_INTERVAL": "1.0", "CHUNK_SIZE": "524288",
            "WINDOW_SIZE": "16", "ACK_EVERY": "4",
            "QUEUE_POLL_INTERVAL": "0.5",
        },
    ),
    "B-onyx-v2": (
        {  # perfil Onyx por defecto (nuevo)
            "POLL_INTERVAL": "0.05", "CHUNK_SIZE": "2097152",
            "WINDOW_SIZE": "32", "ACK_EVERY": "8",
            "QUEUE_POLL_INTERVAL": "0.1",
        },
        {
            "POLL_INTERVAL": "0.1", "CHUNK_SIZE": "524288",
            "WINDOW_SIZE": "32", "ACK_EVERY": "8",
            "QUEUE_POLL_INTERVAL": "0.25",
        },
    ),
    "C-onyx-max": (
        {  # más agresivo: poll 20 ms y ventana 64
            "POLL_INTERVAL": "0.02", "CHUNK_SIZE": "2097152",
            "WINDOW_SIZE": "64", "ACK_EVERY": "8",
            "QUEUE_POLL_INTERVAL": "0.05",
        },
        {
            "POLL_INTERVAL": "0.05", "CHUNK_SIZE": "524288",
            "WINDOW_SIZE": "64", "ACK_EVERY": "8",
            "QUEUE_POLL_INTERVAL": "0.1",
        },
    ),
    "D-onyx-bigchunk": (
        {  # frames s2c de 4 MiB
            "POLL_INTERVAL": "0.05", "CHUNK_SIZE": "4194304",
            "WINDOW_SIZE": "32", "ACK_EVERY": "8",
            "QUEUE_POLL_INTERVAL": "0.1",
        },
        {
            "POLL_INTERVAL": "0.1", "CHUNK_SIZE": "1048576",
            "WINDOW_SIZE": "32", "ACK_EVERY": "8",
            "QUEUE_POLL_INTERVAL": "0.25",
        },
    ),
    "E-onyx-4m-w16": (
        {  # 4 MiB con ventana 16 (64 MiB máx en vuelo)
            "POLL_INTERVAL": "0.05", "CHUNK_SIZE": "4194304",
            "WINDOW_SIZE": "16", "ACK_EVERY": "8",
            "QUEUE_POLL_INTERVAL": "0.1",
        },
        {
            "POLL_INTERVAL": "0.1", "CHUNK_SIZE": "1048576",
            "WINDOW_SIZE": "16", "ACK_EVERY": "8",
            "QUEUE_POLL_INTERVAL": "0.25",
        },
    ),
    "F-onyx-8m-w8": (
        {  # 8 MiB con ventana 8 (64 MiB máx en vuelo)
            "POLL_INTERVAL": "0.05", "CHUNK_SIZE": "8388608",
            "WINDOW_SIZE": "8", "ACK_EVERY": "8",
            "QUEUE_POLL_INTERVAL": "0.1",
        },
        {
            "POLL_INTERVAL": "0.1", "CHUNK_SIZE": "1048576",
            "WINDOW_SIZE": "8", "ACK_EVERY": "8",
            "QUEUE_POLL_INTERVAL": "0.25",
        },
    ),
}

COMMON_ENV = {
    "TODUS_VERIFY_TLS": "true",
    "ENCRYPTION_ENABLED": "true",
    "TODUS_DELETE_AFTER_READ": "true",
    "MAX_SESSIONS": "64",
    "HTTP_TIMEOUT": "20",
    "HTTP_RETRIES": "4",
    "CONNECT_TIMEOUT": "15",
    "LOG_LEVEL": "warn",
}


@dataclass
class ProfileResult:
    name: str
    down_mbps: list = field(default_factory=list)
    up_mbps: list = field(default_factory=list)
    ttfb_ms: list = field(default_factory=list)

    @property
    def best_down(self):
        return max(self.down_mbps) if self.down_mbps else 0.0

    @property
    def median_ttfb(self):
        return statistics.median(self.ttfb_ms) if self.ttfb_ms else 0.0


class OriginHandler(BaseHTTPRequestHandler):
    """Origen HTTP real: sirve el archivo de bajada y traga los POST."""

    def do_GET(self):
        if self.path.startswith("/file"):
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(len(ORIGIN_FILE)))
            self.end_headers()
            self.wfile.write(ORIGIN_FILE)
        elif self.path.startswith("/tiny"):
            self.send_response(200)
            self.send_header("Content-Length", "1024")
            self.end_headers()
            self.wfile.write(b"x" * 1024)
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        remaining = length
        while remaining > 0:
            chunk = self.rfile.read(min(65536, remaining))
            if not chunk:
                break
            remaining -= len(chunk)
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args):
        pass


ORIGIN_FILE = b""


def wait_port(port, timeout=15, host="127.0.0.1"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), 0.3):
                return True
        except OSError:
            time.sleep(0.1)
    return False


def start_process(cmd, extra_env):
    env = {**os.environ, **extra_env}
    return subprocess.Popen(
        cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )


def curl_download(socks_port, url, timeout=120):
    """Descarga vía SOCKS5 y devuelve (bytes, segundos)."""
    t0 = time.perf_counter()
    out = subprocess.run(
        [
            "curl", "-s", "--socks5-hostname", f"127.0.0.1:{socks_port}",
            "--max-time", str(timeout), "-o", "/dev/null",
            "-w", "%{size_download}",
            url,
        ],
        capture_output=True, text=True, timeout=timeout + 10,
    )
    elapsed = time.perf_counter() - t0
    n = int(out.stdout.strip() or 0)
    if n == 0:
        raise RuntimeError(
            f"curl bajada falló (rc={out.returncode}): "
            f"stdout={out.stdout[:120]!r} stderr={out.stderr[:200]!r}"
        )
    return n, elapsed


def curl_upload(socks_port, url, data, timeout=120):
    """Sube un cuerpo conocido vía SOCKS5 (Content-Length explícito para que
    el origen pueda leer el body sin depender de chunked)."""
    with tempfile.NamedTemporaryFile(delete=False, suffix=".bin") as f:
        f.write(data)
        path = f.name
    try:
        t0 = time.perf_counter()
        out = subprocess.run(
            [
                "curl", "-s", "--socks5-hostname", f"127.0.0.1:{socks_port}",
                "--max-time", str(timeout),
                "-X", "POST", "--data-binary", f"@{path}",
                "-o", "/dev/null", "-w", "%{http_code} %{size_upload}",
                "-H", f"Content-Length: {len(data)}",
                url,
            ],
            capture_output=True, text=True, timeout=timeout + 10,
        )
        elapsed = time.perf_counter() - t0
        parts = (out.stdout or "").split()
        code = parts[0] if parts else "0"
        if code != "200":
            raise RuntimeError(
                f"curl subida falló (rc={out.returncode}, http={code}): "
                f"stderr={out.stderr[:200]!r}"
            )
        return len(data), elapsed
    finally:
        os.unlink(path)


def main():
    global ORIGIN_FILE

    parser = argparse.ArgumentParser()
    parser.add_argument("--latency", type=float, default=300.0,
                        help="latencia artificial del mock S3 por petición (ms)")
    parser.add_argument("--size-mib", type=int, default=8,
                        help="tamaño del archivo de bajada (MiB)")
    parser.add_argument("--runs", type=int, default=2, help="repeticiones por perfil")
    parser.add_argument("--profiles", type=str, default="",
                        help="lista de perfiles separada por coma (default: todos)")
    parser.add_argument("--skip-build", action="store_true")
    args = parser.parse_args()

    profiles = PROFILES
    if args.profiles:
        wanted = [p.strip() for p in args.profiles.split(",") if p.strip()]
        profiles = {k: v for k, v in PROFILES.items() if k in wanted}

    # 0. Compilar binarios.
    if not args.skip_build:
        print("== Compilando relay, onyx-client y mocks3 ==")
        for target in ("./cmd/relay", "./cmd/onyx-client", "./tests/mocks3"):
            subprocess.run([GO, "build", "-o", "/tmp/onyx-bench", target], cwd=REPO, check=True)

    os.makedirs("/tmp/onyx-bench", exist_ok=True)
    relay_bin = "/tmp/onyx-bench/relay"
    client_bin = "/tmp/onyx-bench/onyx-client"
    mocks3_bin = "/tmp/onyx-bench/mocks3"

    ORIGIN_FILE = (b"ONYXBENCH" * (1024 * 1024))[: args.size_mib * 1024 * 1024]
    if len(ORIGIN_FILE) < args.size_mib * 1024 * 1024:
        ORIGIN_FILE = (ORIGIN_FILE * (args.size_mib // max(1, len(ORIGIN_FILE) // (1024 * 1024)) + 2))[: args.size_mib * 1024 * 1024]

    # 1. Mock S3 con latencia.
    s3_port = 18081
    mocks3 = start_process([mocks3_bin, "-addr", f"127.0.0.1:{s3_port}",
                            "-latency", f"{args.latency}ms"], {})
    if not wait_port(s3_port):
        print("FATAL: mocks3 no arrancó")
        sys.exit(1)
    bucket = f"http://127.0.0.1:{s3_port}/onyx/vpn"

    # 2. Origen HTTP.
    origin_port = 18082
    origin = ThreadingHTTPServer(("127.0.0.1", origin_port), OriginHandler)
    import threading
    threading.Thread(target=origin.serve_forever, daemon=True).start()

    # 3. Secreto de prueba.
    secret = "11" * 32
    common = {**COMMON_ENV, "PROXY_SHARED_SECRET": secret, "TODUS_BASE_URL": bucket}

    results = {}
    try:
        for name, (relay_env, client_env) in profiles.items():
            print(f"\n== Perfil {name} ==")
            relay = client = None
            socks_port = 18090
            try:
                relay = start_process([relay_bin], {**common, **relay_env, "LOG_LEVEL": "warn"})
                client = start_process([client_bin, "-listen", f"127.0.0.1:{socks_port}"],
                                       {**common, **client_env, "LOG_LEVEL": "error"})
                if not wait_port(socks_port):
                    raise RuntimeError("onyx-client no arrancó")
                time.sleep(0.5)

                result = ProfileResult(name)
                for run in range(args.runs):
                    # Bajada.
                    n, elapsed = curl_download(socks_port, f"http://127.0.0.1:{origin_port}/file.bin")
                    mbps = (n / elapsed) / (1024 * 1024)
                    result.down_mbps.append(mbps)
                    print(f"  bajada  #{run+1}: {n/1024/1024:.1f} MiB en {elapsed:.2f}s = {mbps:.2f} MiB/s")

                    # Subida.
                    up_data = ORIGIN_FILE[: 4 * 1024 * 1024]
                    un, uelapsed = curl_upload(socks_port, f"http://127.0.0.1:{origin_port}/upload", up_data)
                    umbps = (un / uelapsed) / (1024 * 1024)
                    result.up_mbps.append(umbps)
                    print(f"  subida  #{run+1}: {un/1024/1024:.1f} MiB en {uelapsed:.2f}s = {umbps:.2f} MiB/s")

                    # TTFB (descarga de 1 KiB).
                    tn, telapsed = curl_download(socks_port, f"http://127.0.0.1:{origin_port}/tiny.bin")
                    result.ttfb_ms.append(telapsed * 1000)
                    print(f"  latencia #{run+1}: {telapsed*1000:.0f} ms")
                results[name] = result
            finally:
                for p in (client, relay):
                    if p:
                        p.send_signal(signal.SIGTERM)
                        try:
                            p.wait(8)
                        except subprocess.TimeoutExpired:
                            p.kill()
                time.sleep(0.6)
    finally:
        mocks3.send_signal(signal.SIGTERM)
        origin.shutdown()

    # ── Informe ──────────────────────────────────────────────────────────
    print("\n" + "=" * 74)
    print(f"{'perfil':<20}{'bajada máx (MiB/s)':>20}{'subida máx':>14}{'TTFB med':>12}")
    print("-" * 74)
    for name, r in results.items():
        print(f"{name:<20}{r.best_down:>20.2f}{max(r.up_mbps):>14.2f}{r.median_ttfb:>10.0f}ms")
    print("=" * 74)

    winner = max(results.values(), key=lambda r: r.best_down)
    print(f"\n>> GANADOR: {winner.name} "
          f"({winner.best_down:.2f} MiB/s bajada, TTFB {winner.median_ttfb:.0f} ms)")
    relay_env, client_env = PROFILES[winner.name]
    print("\n>> Variables del relay (GitHub Actions / .env):")
    for k, v in relay_env.items():
        print(f"   {k}={v}")
    print(">> Variables del cliente (APK OnyxVPN → Ajustes):")
    for k, v in client_env.items():
        print(f"   {k}={v}")

    with open("/tmp/onyx-bench/results.json", "w") as f:
        json.dump({n: {"down": r.down_mbps, "up": r.up_mbps, "ttfb": r.ttfb_ms}
                   for n, r in results.items()}, f, indent=2)
    print("\nResultados en /tmp/onyx-bench/results.json")


if __name__ == "__main__":
    main()
