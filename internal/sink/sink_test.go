package sink

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/nik-syse/vectorgate/internal/batcher"
	"github.com/nik-syse/vectorgate/internal/quant"
)

func sampleRecord(docID, collection string, vec []float32) batcher.QuantizedRecord {
	norm := make([]float32, len(vec))
	copy(norm, vec)
	quant.NormalizeL2(norm)
	return batcher.QuantizedRecord{
		DocID:      docID,
		Collection: collection,
		ShardID:    "shard-0",
		VectorSQ8:  quant.QuantizeSQ8(norm),
		Metadata:   map[string]string{"src": "test"},
	}
}

func TestQdrantSinkUpsertSwapSearch(t *testing.T) {
	var seenUpsert, seenAlias, seenSearch bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("api-key") != "secret-key" {
			t.Errorf("missing api-key header")
		}
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/collections/docs_blue/points":
			var payload map[string]any
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Errorf("decode upsert: %v", err)
			}
			pts, _ := payload["points"].([]any)
			if len(pts) != 1 {
				t.Errorf("expected 1 point, got %d", len(pts))
			}
			seenUpsert = true
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/collections/aliases":
			var payload struct {
				Actions []map[string]map[string]string `json:"actions"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Errorf("decode alias swap: %v", err)
			}
			if len(payload.Actions) != 2 {
				t.Errorf("expected delete+create alias actions, got %+v", payload.Actions)
			}
			seenAlias = true
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/collections/docs_live/points/search":
			seenSearch = true
			_, _ = w.Write([]byte(`{"result":[{"id":1,"score":0.99,"payload":{"doc_id":"doc-42"}}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	s := NewQdrantSink(srv.URL, "secret-key", 2*time.Second)
	rec := sampleRecord("doc-42", "docs_blue", []float32{0.8, 0.2, 0.1, 0.5})
	if err := s.UpsertBatch(ctx, "shard-0", []batcher.QuantizedRecord{rec}); err != nil {
		t.Fatalf("UpsertBatch: %v", err)
	}
	if err := s.SwapAlias(ctx, "docs_live", "docs_green"); err != nil {
		t.Fatalf("SwapAlias: %v", err)
	}
	hits, err := s.Search(ctx, "docs_live", rec.VectorSQ8, 3)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if !seenUpsert || !seenAlias || !seenSearch {
		t.Fatalf("expected all 3 endpoints hit: upsert=%v alias=%v search=%v", seenUpsert, seenAlias, seenSearch)
	}
	if len(hits) != 1 || hits[0].DocID != "doc-42" || hits[0].Score < 0.9 {
		t.Fatalf("unexpected search hits: %+v", hits)
	}
}

func TestMilvusSinkUpsertSwapSearch(t *testing.T) {
	var seenUpsert, seenAlias, seenSearch bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok-123" {
			t.Errorf("missing bearer auth header")
		}
		switch r.URL.Path {
		case "/v2/vectordb/entities/upsert":
			var payload map[string]any
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Errorf("decode upsert: %v", err)
			}
			if payload["collectionName"] != "docs_green" {
				t.Errorf("unexpected collectionName: %v", payload["collectionName"])
			}
			seenUpsert = true
			_, _ = w.Write([]byte(`{"code":0,"data":{"upsertCount":1}}`))
		case "/v2/vectordb/aliases/alter":
			var payload map[string]string
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Errorf("decode alias alter: %v", err)
			}
			if payload["aliasName"] != "docs_live" || payload["collectionName"] != "docs_green" {
				t.Errorf("unexpected alias payload: %+v", payload)
			}
			seenAlias = true
			_, _ = w.Write([]byte(`{"code":0}`))
		case "/v2/vectordb/entities/search":
			seenSearch = true
			_, _ = w.Write([]byte(`{"code":0,"data":[{"id":"doc-99","distance":0.97}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	s := NewMilvusSink(srv.URL, "tok-123", 2*time.Second)
	rec := sampleRecord("doc-99", "docs_green", []float32{0.3, 0.7, 0.4, 0.1})
	if err := s.UpsertBatch(ctx, "shard-0", []batcher.QuantizedRecord{rec}); err != nil {
		t.Fatalf("UpsertBatch: %v", err)
	}
	if err := s.SwapAlias(ctx, "docs_live", "docs_green"); err != nil {
		t.Fatalf("SwapAlias: %v", err)
	}
	hits, err := s.Search(ctx, "docs_live", rec.VectorSQ8, 3)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if !seenUpsert || !seenAlias || !seenSearch {
		t.Fatalf("expected all 3 endpoints hit: upsert=%v alias=%v search=%v", seenUpsert, seenAlias, seenSearch)
	}
	if len(hits) != 1 || hits[0].DocID != "doc-99" || hits[0].Score < 0.9 {
		t.Fatalf("unexpected search hits: %+v", hits)
	}
}

func TestWALSinkPersistsAndReplaysAcrossRestart(t *testing.T) {
	ctx := context.Background()
	walPath := filepath.Join(t.TempDir(), "test.wal")

	s1, err := OpenWALSink(walPath)
	if err != nil {
		t.Fatalf("OpenWALSink 1: %v", err)
	}
	target := sampleRecord("doc-hit", "docs_v1", []float32{1.0, 0.0, 0.0, 0.0})
	other := sampleRecord("doc-miss", "docs_v1", []float32{0.0, 1.0, 0.0, 0.0})
	if err := s1.UpsertBatch(ctx, "shard-0", []batcher.QuantizedRecord{target, other}); err != nil {
		t.Fatalf("UpsertBatch: %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	s2, err := OpenWALSink(walPath)
	if err != nil {
		t.Fatalf("OpenWALSink 2: %v", err)
	}
	defer s2.Close()

	if err := s2.SwapAlias(ctx, "docs_live", "docs_v1"); err != nil {
		t.Fatalf("SwapAlias: %v", err)
	}
	hits, err := s2.Search(ctx, "docs_live", target.VectorSQ8, 2)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(hits) != 2 || hits[0].DocID != "doc-hit" || hits[0].Score < 0.99 {
		t.Fatalf("expected doc-hit ranked first with cosine >0.99, got %+v", hits)
	}
}
