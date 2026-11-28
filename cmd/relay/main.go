// Command relay — servidor del relay Onyx (egress): sondea el bucket, diala
// los destinos y transporta TCP/UDP de vuelta como objetos.
//
// Despliegue previsto: GitHub Actions (ver .github/workflows/relay.yml),
// VPS o Docker. Configuración por .env o variables de entorno (config.go).
package main

import (
	"fmt"
	"log/slog"
	"os"

	"onyx-relay/internal/relay"
)

func main() {
	settings, err := relay.LoadSettings()
	if err != nil {
		fmt.Fprintf(os.Stderr, "config inválida: %v\n", err)
		os.Exit(1)
	}
	relay.InitLogger(settings.LogLevel)
	slog.Info("iniciando onyx relay",
		"base_url", settings.BaseURL,
		"encryption", settings.EncryptionEnabled,
		"max_sessions", settings.MaxSessions,
		"chunk_size", settings.ChunkSize,
		"window", settings.WindowSize,
		"ack_every", settings.AckEvery,
		"poll_interval", settings.PollInterval.String(),
		"udp_poll_interval", settings.UDPPollInterval.String(),
		"allowlist_rules", len(settings.Allowlist),
		"session_max_duration", settings.SessionMaxDuration.String(),
		"shutdown_timeout", settings.ShutdownTimeout.String(),
	)

	server := relay.NewServer(settings)
	ctx := relay.SetupSignalContext()

	go server.Heartbeat(ctx)
	server.Run(ctx)
}
