package sink

import (
	"context"
	"fmt"
	"sync"

	"github.com/nik-syse/vectorgate/internal/batcher"
	"github.com/nik-syse/vectorgate/internal/quant"
	"github.com/nik-syse/vectorgate/internal/wal"
)

// WALSink durably appends every quantized vector batch to an IEEE CRC32 binary WAL
// and maintains an in-memory SQ8 index rebuilt on restart for zero-dequantization Top-K search.
type WALSink struct {
	log *wal.Log

	mu      sync.RWMutex
	corpora map[string][]quant.Candidate
	aliases map[string]string
}

// OpenWALSink opens (or creates) the binary WAL at path and replays durable entries into memory.
func OpenWALSink(path string) (*WALSink, error) {
	log, err := wal.Open(path)
	if err != nil {
		return nil, err
	}
	entries, err := log.Replay()
	if err != nil {
		_ = log.Close()
		return nil, fmt.Errorf("replay wal %s: %w", path, err)
	}

	corpora := make(map[string][]quant.Candidate)
	for _, e := range entries {
		corpora[e.Collection] = append(corpora[e.Collection], quant.Candidate{
			DocID:  e.DocID,
			Vector: e.Vector,
		})
	}
	return &WALSink{
		log:     log,
		corpora: corpora,
		aliases: make(map[string]string),
	}, nil
}

func (s *WALSink) UpsertBatch(_ context.Context, _ string, batch []batcher.QuantizedRecord) error {
	for _, rec := range batch {
		if err := s.log.Append(rec.DocID, rec.Collection, rec.VectorSQ8); err != nil {
			return err
		}
	}

	s.mu.Lock()
	for _, rec := range batch {
		s.corpora[rec.Collection] = append(s.corpora[rec.Collection], quant.Candidate{
			DocID:  rec.DocID,
			Vector: rec.VectorSQ8,
		})
	}
	s.mu.Unlock()
	return nil
}

func (s *WALSink) SwapAlias(_ context.Context, aliasName, targetCollection string) error {
	if aliasName == "" || targetCollection == "" {
		return fmt.Errorf("aliasName and targetCollection are required")
	}
	s.mu.Lock()
	s.aliases[aliasName] = targetCollection
	s.mu.Unlock()
	return nil
}

func (s *WALSink) Search(_ context.Context, collection string, query quant.SQ8Vector, k int) ([]quant.ScoredHit, error) {
	s.mu.RLock()
	if target, ok := s.aliases[collection]; ok {
		collection = target
	}
	src := s.corpora[collection]
	corpus := make([]quant.Candidate, len(src))
	copy(corpus, src)
	s.mu.RUnlock()

	return quant.TopKSQ8(query, corpus, k), nil
}

func (s *WALSink) Close() error {
	return s.log.Close()
}
