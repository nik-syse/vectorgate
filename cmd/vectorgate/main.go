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
	"strings"
	"syscall"
	"time"

	"github.com/nik-syse/vectorgate/internal/batcher"
	"github.com/nik-syse/vectorgate/internal/ingest"
	"github.com/nik-syse/vectorgate/internal/quant"
	"github.com/nik-syse/vectorgate/internal/shard"
	"github.com/nik-syse/vectorgate/internal/sink"
)

func main() {
	addr := flag.String("listen", ":8098", "HTTP ingestion & admin address")
	collection := flag.String("collection", "enterprise_docs_v1_blue", "Initial active vector collection")
	aliasName := flag.String("alias", "enterprise_docs_live", "Public collection alias managed during blue/green swaps")
	sinkKind := flag.String("sink", "wal", "Downstream sink backend: wal, qdrant, or milvus")
	walPath := flag.String("wal-path", "vectorgate.wal", "WAL file path when -sink=wal")
	qdrantURL := flag.String("qdrant-url", "", "Qdrant REST base URL when -sink=qdrant (e.g. http://localhost:6333)")
	qdrantAPIKey := flag.String("qdrant-api-key", os.Getenv("QDRANT_API_KEY"), "Optional Qdrant API key")
	milvusURL := flag.String("milvus-url", "", "Milvus v2 REST base URL when -sink=milvus (e.g. http://localhost:19530)")
	milvusToken := flag.String("milvus-token", os.Getenv("MILVUS_TOKEN"), "Optional Milvus bearer token")
	kafkaBrokers := flag.String("kafka-brokers", "", "Comma-separated Kafka/Redpanda seed brokers for franz-go consumer")
	kafkaTopic := flag.String("kafka-topic", "", "Kafka topic containing JSON DocRecord embeddings")
	kafkaGroup := flag.String("kafka-group", "vectorgate-ingestor", "Kafka consumer group ID")
	flag.Parse()

	var (
		vecSink sink.VectorSink
		err     error
	)
	switch *sinkKind {
	case "wal":
		vecSink, err = sink.OpenWALSink(*walPath)
		if err != nil {
			log.Fatalf("open WAL sink %s: %v", *walPath, err)
		}
		_ = vecSink.SwapAlias(context.Background(), *aliasName, *collection)
	case "qdrant":
		if *qdrantURL == "" {
			log.Fatalf("-qdrant-url is required when -sink=qdrant")
		}
		vecSink = sink.NewQdrantSink(*qdrantURL, *qdrantAPIKey, 10*time.Second)
	case "milvus":
		if *milvusURL == "" {
			log.Fatalf("-milvus-url is required when -sink=milvus")
		}
		vecSink = sink.NewMilvusSink(*milvusURL, *milvusToken, 10*time.Second)
	default:
		log.Fatalf("invalid -sink %q (expected wal, qdrant, or milvus)", *sinkKind)
	}
	defer func() { _ = vecSink.Close() }()

	ring := shard.NewConsistentRing(64, "shard-0", "shard-1", "shard-2", "shard-3")
	alias := shard.NewAliasRouter(*collection)
	pipe := batcher.NewPipeline(ring, alias, 256, 25*time.Millisecond, 4, vecSink.UpsertBatch)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *kafkaBrokers != "" && *kafkaTopic != "" {
		brokers := strings.Split(*kafkaBrokers, ",")
		for i := range brokers {
			brokers[i] = strings.TrimSpace(brokers[i])
		}
		go func() {
			if err := ingest.RunKafkaConsumer(ctx, ingest.KafkaConfig{
				Brokers: brokers,
				Topic:   *kafkaTopic,
				Group:   *kafkaGroup,
			}, pipe); err != nil && ctx.Err() == nil {
				log.Printf("kafka consumer exited: %v", err)
			}
		}()
	}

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

	mux.HandleFunc("/v1/search", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Collection string    `json:"collection"`
			Embedding  []float32 `json:"embedding"`
			TopK       int       `json:"top_k"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Embedding) == 0 {
			http.Error(w, "valid embedding array required", http.StatusBadRequest)
			return
		}
		col := req.Collection
		if col == "" {
			col = *aliasName
		}
		if req.TopK <= 0 {
			req.TopK = 5
		}
		vec := make([]float32, len(req.Embedding))
		copy(vec, req.Embedding)
		quant.NormalizeL2(vec)
		hits, err := vecSink.Search(r.Context(), col, quant.QuantizeSQ8(vec), req.TopK)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"collection": col,
			"hits":       hits,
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
		if err := vecSink.SwapAlias(r.Context(), *aliasName, req.Target); err != nil {
			http.Error(w, fmt.Sprintf("downstream alias swap failed: %v", err), http.StatusBadGateway)
			return
		}
		prev := alias.Swap(req.Target)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"alias":    *aliasName,
			"previous": prev,
			"active":   alias.Current(),
		})
	})

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "vectorgate_ingested_docs_total %d\n", pipe.IngestedDocs.Load())
		fmt.Fprintf(w, "vectorgate_deduplicated_docs_total %d\n", pipe.Deduplicated.Load())
		fmt.Fprintf(w, "vectorgate_flushed_batches_total %d\n", pipe.FlushedBatches.Load())
		fmt.Fprintf(w, "vectorgate_sink_errors_total %d\n", pipe.SinkErrors.Load())
		fmt.Fprintf(w, "vectorgate_alias_swaps_total %d\n", alias.SwapCount())
	})

	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		log.Printf("vectorgate listening on %s (sink=%s, alias=%s, active=%s)", *addr, *sinkKind, *aliasName, alias.Current())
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
