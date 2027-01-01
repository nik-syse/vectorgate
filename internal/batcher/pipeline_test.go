package batcher

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nik-syse/vectorgate/internal/shard"
)

func TestPipeline_BurstIngestionDedupAndZeroDowntimeAliasSwap(t *testing.T) {
	ring := shard.NewConsistentRing(32, "shard-a", "shard-b", "shard-c", "shard-d")
	alias := shard.NewAliasRouter("milvus_blue")

	var sinkCount atomic.Uint64
	var sawBlue, sawGreen atomic.Bool

	pipe := NewPipeline(ring, alias, 128, 10*time.Millisecond, 4, func(_ context.Context, _ string, batch []QuantizedRecord) error {
		for _, rec := range batch {
			if rec.Collection == "milvus_blue" {
				sawBlue.Store(true)
			}
			if rec.Collection == "milvus_green" {
				sawGreen.Store(true)
			}
		}
		sinkCount.Add(uint64(len(batch)))
		return nil
	})

	const uniqueDocs = 5000
	emb := make([]float32, 128)
	for i := range emb {
		emb[i] = float32(i+1) * 0.01
	}

	var wg sync.WaitGroup
	for w := 0; w < 5; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < uniqueDocs/5; i++ {
				if worker == 2 && i == 250 {
					// Trigger live zero-downtime blue -> green collection hot-swap mid-burst!
					alias.Swap("milvus_green")
				}
				id := fmt.Sprintf("doc-%d-%d", worker, i)
				_, err := pipe.Submit(context.Background(), DocRecord{DocID: id, Embedding: emb})
				if err != nil {
					t.Errorf("submit err: %v", err)
				}
				// Re-submit duplicate every 25th doc to test idempotency filter
				if i%25 == 0 {
					_, _ = pipe.Submit(context.Background(), DocRecord{DocID: id, Embedding: emb})
				}
			}
		}(w)
	}
	wg.Wait()
	pipe.Close()

	if sinkCount.Load() != uniqueDocs {
		t.Fatalf("expected %d unique docs flushed with zero drops, got %d", uniqueDocs, sinkCount.Load())
	}
	if pipe.Deduplicated.Load() == 0 {
		t.Fatalf("expected duplicate Kafka retries to be filtered")
	}
	if !sawBlue.Load() || !sawGreen.Load() {
		t.Fatalf("expected zero-downtime traffic across both blue and green collections")
	}
}
