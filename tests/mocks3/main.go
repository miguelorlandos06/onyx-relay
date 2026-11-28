// Command mocks3 — bucket S3 en memoria para pruebas y benchmarks del relay.
//
// Semántica idéntica a la mínima que usa el relay: PUT (200), GET (200/404),
// DELETE (204). Sin auth. Con latencia artificial configurable por petición
// para simular el RTT del bucket real sin gastar cuota.
//
// Uso: mocks3 [-addr 127.0.0.1:8099] [-latency 40ms]
package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8099", "dirección de escucha")
	latency := flag.Duration("latency", 40*time.Millisecond, "latencia artificial por petición")
	flag.Parse()

	var mu sync.Map
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if *latency > 0 {
			time.Sleep(*latency)
		}
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			mu.Store(key, body)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			if v, ok := mu.Load(key); ok {
				w.WriteHeader(http.StatusOK)
				w.Write(v.([]byte))
			} else {
				w.WriteHeader(http.StatusNotFound)
			}
		case http.MethodDelete:
			mu.Delete(key)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	fmt.Printf("mocks3 escuchando en http://%s (latencia %s)\n", *addr, *latency)
	log.Fatal(http.ListenAndServe(*addr, mux))
}
