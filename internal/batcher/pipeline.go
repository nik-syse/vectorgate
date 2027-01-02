// Package batcher coalesces high-velocity document vector streams into SQ8-compressed shard batches
// with idempotent message-ID deduplication and zero-downtime collection alias routing.
package batcher

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nik-syse/vectorgate/internal/quant"
	"github.com/nik-syse/vectorgate/internal/shard"
)

// DocRecord represents an incoming document chunk embedding from a Kafka / gRPC producer.
type DocRecord struct {
	DocID     string            `json:"doc_id"`
	Embedding []float32         `json:"embedding"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

// QuantizedRecord is the wire-compressed representation dispatched to a Milvus / Qdrant shard.
type QuantizedRecord struct {
	DocID      string            `json:"doc_id"`
	Collection string            `json:"collection"`
	ShardID    string            `json:"shard_id"`
	VectorSQ8  quant.SQ8Vector   `json:"vector_sq8"`
	Metadata   map[string]string `json:"metadata,omitempty"`
}

// SinkFunc flushes a coalesced shard batch to downstream vector storage.
type SinkFunc func(ctx context.Context, shardID string, batch []QuantizedRecord) error

// Pipeline coordinates concurrent SQ8 compression, consistent-hash sharding, and micro-batch flushing.
type Pipeline struct {
	ring          *shard.ConsistentRing
	alias         *shard.AliasRouter
	sink          SinkFunc
	maxBatchSize  int
	flushInterval time.Duration

	dedupMu   sync.Mutex
	seenOrder []string
	seenSet   map[string]struct{}
	dedupCap  int

	inCh          chan QuantizedRecord
	wg            sync.WaitGroup
	IngestedDocs   atomic.Uint64
	Deduplicated   atomic.Uint64
	FlushedBatches atomic.Uint64
	SinkErrors     atomic.Uint64
}

func NewPipeline(
	ring *shard.ConsistentRing,
	alias *shard.AliasRouter,
	maxBatchSize int,
	flushInterval time.Duration,
	workers int,
	sink SinkFunc,
) *Pipeline {
	if maxBatchSize <= 0 {
		maxBatchSize = 256
	}
	if flushInterval <= 0 {
		flushInterval = 20 * time.Millisecond
	}
	if workers <= 0 {
		workers = 4
	}
	p := &Pipeline{
		ring:          ring,
		alias:         alias,
		sink:          sink,
		maxBatchSize:  maxBatchSize,
		flushInterval: flushInterval,
		seenSet:       make(map[string]struct{}, 16384),
		dedupCap:      16384,
		inCh:          make(chan QuantizedRecord, maxBatchSize*workers*4),
	}

	for w := 0; w < workers; w++ {
		p.wg.Add(1)
		go p.workerLoop()
	}
	return p
}

// Submit deduplicates, L2-normalizes, SQ8-quantizes, and routes a document embedding.
func (p *Pipeline) Submit(ctx context.Context, rec DocRecord) (accepted bool, err error) {
	if p.isDuplicate(rec.DocID) {
		p.Deduplicated.Add(1)
		return false, nil
	}

	vecCopy := make([]float32, len(rec.Embedding))
	copy(vecCopy, rec.Embedding)
	quant.NormalizeL2(vecCopy)
	sq8 := quant.QuantizeSQ8(vecCopy)

	qRec := QuantizedRecord{
		DocID:      rec.DocID,
		Collection: p.alias.Current(),
		ShardID:    p.ring.Locate(rec.DocID),
		VectorSQ8:  sq8,
		Metadata:   rec.Metadata,
	}

	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case p.inCh <- qRec:
		return true, nil
	}
}

func (p *Pipeline) isDuplicate(docID string) bool {
	if docID == "" {
		return false
	}
	p.dedupMu.Lock()
	defer p.dedupMu.Unlock()
	if _, exists := p.seenSet[docID]; exists {
		return true
	}
	if len(p.seenOrder) >= p.dedupCap {
		oldest := p.seenOrder[0]
		p.seenOrder = p.seenOrder[1:]
		delete(p.seenSet, oldest)
	}
	p.seenSet[docID] = struct{}{}
	p.seenOrder = append(p.seenOrder, docID)
	return false
}

func (p *Pipeline) workerLoop() {
	defer p.wg.Done()
	buckets := make(map[string][]QuantizedRecord)
	ticker := time.NewTicker(p.flushInterval)
	defer ticker.Stop()

	flushShard := func(shardID string) {
		batch := buckets[shardID]
		if len(batch) == 0 {
			return
		}
		delete(buckets, shardID)
		if p.sink != nil {
			if err := p.sink(context.Background(), shardID, batch); err != nil {
				p.SinkErrors.Add(1)
				return
			}
		}
		p.IngestedDocs.Add(uint64(len(batch)))
		p.FlushedBatches.Add(1)
	}

	flushAll := func() {
		for s := range buckets {
			flushShard(s)
		}
	}

	for {
		select {
		case rec, ok := <-p.inCh:
			if !ok {
				flushAll()
				return
			}
			buckets[rec.ShardID] = append(buckets[rec.ShardID], rec)
			if len(buckets[rec.ShardID]) >= p.maxBatchSize {
				flushShard(rec.ShardID)
			}
		case <-ticker.C:
			flushAll()
		}
	}
}

func (p *Pipeline) Close() {
	close(p.inCh)
	p.wg.Wait()
}
