// Command reproapp is a minimal Apache Pulsar producer that demonstrates the
// Keploy Pulsar payload-aware mock-mismatch behaviour during record/replay.
//
// It exposes a tiny HTTP API:
//
//	GET /order    -> synchronously produces ONE JSON message to Pulsar, then
//	                 returns 200 {"message":"order dispatched"}; on a produce
//	                 failure it returns 500.
//	GET /healthz  -> 200 (readiness probe)
//
// The produced message carries a non-deterministic field (a crypto/rand nonce
// plus an emit timestamp). That is the whole point:
//
//   - During `keploy record` the real broker acks the SEND and /order returns 200.
//   - During replay the handler runs again and generates a FRESH nonce, so the
//     live SEND payload differs from the recorded mock on a field that is NOT
//     configured as body-noise. Keploy's payload-aware Pulsar matcher rejects
//     the SEND, the producer's Send times out, and /order returns 500 — a clean,
//     reproducible 200 -> 500 divergence you can use to exercise mock-mismatch
//     reporting and noise configuration.
//
// Configuration (all optional, via env):
//
//	PULSAR_URL    pulsar broker URL      (default pulsar://pulsar:6650)
//	PULSAR_TOPIC  topic to produce to    (default persistent://public/default/repro-events)
//	HTTP_ADDR     HTTP listen address    (default :8080)
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// nonce returns a fresh random hex string. crypto/rand reads the OS RNG, which
// Keploy does not virtualize, so the value differs on every process — i.e. it
// differs between the record run and the replay run, which is exactly the
// payload divergence this demo relies on.
func nonce() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func main() {
	addr := env("PULSAR_URL", "pulsar://pulsar:6650")
	topic := env("PULSAR_TOPIC", "persistent://public/default/repro-events")
	httpAddr := env("HTTP_ADDR", ":8080")

	// One long-lived client/producer, like a real service.
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL:               addr,
		OperationTimeout:  8 * time.Second,
		ConnectionTimeout: 8 * time.Second,
	})
	if err != nil {
		log.Fatalf("[reproapp] new client: %v", err)
	}
	producer, err := client.CreateProducer(pulsar.ProducerOptions{Topic: topic})
	if err != nil {
		log.Fatalf("[reproapp] create producer: %v", err)
	}

	http.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })

	http.HandleFunc("/order", func(w http.ResponseWriter, r *http.Request) {
		// Deterministic business fields + a non-deterministic emit stamp and
		// nonce. orderId/status are fixed so the ONLY cross-run difference is
		// the noise (eventTs, nonce).
		body, _ := json.Marshal(map[string]any{
			"orderId": "order-1",
			"status":  "DISPATCHED",
			"eventTs": time.Now().UnixNano(),
			"nonce":   nonce(),
		})
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		_, err := producer.Send(ctx, &pulsar.ProducerMessage{Payload: body})
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]string{"message": "Internal Server Error", "error": err.Error()})
			log.Printf("[reproapp] produce FAILED: %v", err)
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]string{"message": "order dispatched"})
	})

	log.Printf("[reproapp] listening %s, pulsar=%s topic=%s", httpAddr, addr, topic)
	fmt.Fprintln(os.Stderr, "[reproapp] ready")
	log.Fatal(http.ListenAndServe(httpAddr, nil))
}
