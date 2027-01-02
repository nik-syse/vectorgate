// Package sink implements durable storage and external vector database clients
// (WAL-backed local SQ8 store, Qdrant REST, and Milvus v2 REST) for vectorgate.
package sink

import (
	"context"
	"encoding/binary"
	"hash/fnv"

	"github.com/nik-syse/vectorgate/internal/batcher"
	"github.com/nik-syse/vectorgate/internal/quant"
)

// VectorSink receives flushed shard batches, executes downstream alias cutovers,
// and serves nearest-neighbor Top-K queries.
type VectorSink interface {
	UpsertBatch(ctx context.Context, shardID string, batch []batcher.QuantizedRecord) error
	SwapAlias(ctx context.Context, aliasName, targetCollection string) error
	Search(ctx context.Context, collection string, query quant.SQ8Vector, k int) ([]quant.ScoredHit, error)
	Close() error
}

// groupByCollection partitions a mixed shard batch by its target collection name.
func groupByCollection(batch []batcher.QuantizedRecord) map[string][]batcher.QuantizedRecord {
	grouped := make(map[string][]batcher.QuantizedRecord)
	for _, rec := range batch {
		grouped[rec.Collection] = append(grouped[rec.Collection], rec)
	}
	return grouped
}

// stablePointID hashes a string document ID into a deterministic uint64 point ID.
func stablePointID(docID string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(docID))
	sum := h.Sum(nil)
	return binary.LittleEndian.Uint64(sum)
}
