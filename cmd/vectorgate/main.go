// Command vectorgate runs the distributed SQ8 vector micro-batch ingestion service.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nik-syse/vectorgate/internal/batcher"
	"github.com/nik-syse/vectorgate/internal/shard"
)

func main() {
	addr := flag.String("listen", ":8098", "HTTP ingestion & admin address")
	collection := flag.String("collection", "enterprise_docs_v1_blue", "Initial active vector collection")
	flag.Parse()

	ring := shard.NewConsistentRing(64, "milvus-shard-0", "milvus-shard-1", "milvus-shard-2", "milvus-shard-3")
	alias := shard.NewAliasRouter(*collection)
	pipe := batcher.NewPipeline(ring, alias, 256, 25*time.Millisecond, 4, nil)

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/upsert", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var rec batcher.DocRecord
		if err := json.NewDecoder(r.Body).Decode(&rec); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		accepted, err := pipe.Submit(r.Context(), rec)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"accepted":   accepted,
			"collection": alias.Current(),
			"shard":      ring.Locate(rec.DocID),
		})
	})

	mux.HandleFunc("/v1/alias/swap", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Target string `json:"target_collection"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Target == "" {
			http.Error(w, "target_collection required", http.StatusBadRequest)
			return
		}
		prev := alias.Swap(req.Target)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"previous": prev, "active": alias.Current()})
	})

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "vectorgate_ingested_docs_total %d\n", pipe.IngestedDocs.Load())
		fmt.Fprintf(w, "vectorgate_deduplicated_docs_total %d\n", pipe.Deduplicated.Load())
		fmt.Fprintf(w, "vectorgate_flushed_batches_total %d\n", pipe.FlushedBatches.Load())
		fmt.Fprintf(w, "vectorgate_alias_swaps_total %d\n", alias.SwapCount())
	})

	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("vectorgate listening on %s (active collection: %s)", *addr, alias.Current())
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	pipe.Close()
}
