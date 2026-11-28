// Command onyx-client — cliente de escritorio del relay Onyx: un SOCKS5
// local (127.0.0.1:1080) que transporta TCP y UDP a través del bucket con
// el mismo protocolo binario que la APK OnyxVPN (frames TDV2, lotes TDU2,
// sobres TDS2/TDS3).
//
// Uso:
//
//	onyx-client [-listen 127.0.0.1:1080] [-bucket URL] [-secret HEX]
//
// Configuración adicional por las mismas variables de entorno que el
// servidor (POLL_INTERVAL, CHUNK_SIZE, WINDOW_SIZE, ACK_EVERY, …).
// Luego: curl --socks5 127.0.0.1:1080 https://example.com
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"onyx-relay/internal/relay"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:1080", "dirección SOCKS5 local")
	bucket := flag.String("bucket", "", "URL del bucket/prefijo (default: TODUS_BASE_URL o el buzón Onyx)")
	secret := flag.String("secret", "", "secreto compartido en hex 64 (default: PROXY_SHARED_SECRET)")
	verbose := flag.Bool("v", false, "log verbose (debug)")
	flag.Parse()

	if *bucket != "" {
		os.Setenv("TODUS_BASE_URL", *bucket)
	}
	if *secret != "" {
		os.Setenv("PROXY_SHARED_SECRET", *secret)
	}
	if *verbose {
		os.Setenv("LOG_LEVEL", "debug")
	}

	settings, err := relay.LoadSettings()
	if err != nil {
		fmt.Fprintf(os.Stderr, "config inválida: %v\n", err)
		os.Exit(1)
	}
	relay.InitLogger(settings.LogLevel)

	client := relay.NewClient(settings)

	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigCh
		slog.Info("señal recibida, cerrando cliente…")
		cancel()
		<-sigCh
		os.Exit(130)
	}()

	if err := client.ServeSOCKS5(ctx, *listen); err != nil {
		slog.Error("onyx-client terminó con error", "err", err)
		os.Exit(1)
	}
}
