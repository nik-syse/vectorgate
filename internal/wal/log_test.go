package wal

import (
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/nik-syse/vectorgate/internal/quant"
)

func makeSQ8(seed int64, dim int) quant.SQ8Vector {
	rng := rand.New(rand.NewSource(seed))
	vec := make([]float32, dim)
	for i := range vec {
		vec[i] = float32(rng.NormFloat64())
	}
	return quant.QuantizeSQ8(quant.NormalizeL2(vec))
}

func TestWAL_AppendReplayResetAndCRC32CorruptionDetection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ingest.wal")
	logFile, err := Open(path)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	defer logFile.Close()

	if err := logFile.Append("doc-1", "col_blue", makeSQ8(1, 64)); err != nil {
		t.Fatalf("append doc-1: %v", err)
	}
	if err := logFile.Append("doc-2", "col_green", makeSQ8(2, 64)); err != nil {
		t.Fatalf("append doc-2: %v", err)
	}

	entries, err := logFile.Replay()
	if err != nil {
		t.Fatalf("replay valid wal: %v", err)
	}
	if len(entries) != 2 || entries[0].DocID != "doc-1" || entries[1].Collection != "col_green" {
		t.Fatalf("unexpected replayed entries: %+v", entries)
	}

	// Flip a byte inside the payload to verify CRC32 integrity detection
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read raw wal: %v", err)
	}
	raw[len(raw)-5] ^= 0xFF
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("write corrupted wal: %v", err)
	}
	if _, err := logFile.Replay(); err == nil {
		t.Fatalf("expected CRC32 corruption error on tampered WAL")
	}

	if err := logFile.Reset(); err != nil {
		t.Fatalf("reset wal: %v", err)
	}
	empty, err := logFile.Replay()
	if err != nil || len(empty) != 0 {
		t.Fatalf("expected empty WAL after reset, got len=%d err=%v", len(empty), err)
	}
}

func BenchmarkWALAppend_1024d(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.wal")
	logFile, err := Open(path)
	if err != nil {
		b.Fatalf("open bench wal: %v", err)
	}
	defer logFile.Close()

	vec := makeSQ8(42, 1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := logFile.Append("doc-bench", "enterprise_v1", vec); err != nil {
			b.Fatal(err)
		}
	}
}
