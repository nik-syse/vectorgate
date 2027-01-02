package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/nik-syse/vectorgate/internal/batcher"
	"github.com/nik-syse/vectorgate/internal/quant"
)

// MilvusSink writes vectors, alters collection aliases, and searches via Milvus v2 REST API.
type MilvusSink struct {
	baseURL    string
	token      string
	client     *http.Client
	maxRetries int
}

func NewMilvusSink(baseURL, token string, timeout time.Duration) *MilvusSink {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &MilvusSink{
		baseURL:    strings.TrimRight(baseURL, "/"),
		token:      token,
		client:     &http.Client{Timeout: timeout},
		maxRetries: 2,
	}
}

func (s *MilvusSink) doJSON(ctx context.Context, path string, body any, out any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	url := s.baseURL + path

	var lastErr error
	for attempt := 0; attempt <= s.maxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt) * 25 * time.Millisecond):
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		if s.token != "" {
			req.Header.Set("Authorization", "Bearer "+s.token)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		respBody, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		if resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("milvus %s returned %d: %s", path, resp.StatusCode, string(respBody))
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("milvus %s returned %d: %s", path, resp.StatusCode, string(respBody))
		}
		if out != nil && len(respBody) > 0 {
			if err := json.Unmarshal(respBody, out); err != nil {
				return fmt.Errorf("decode milvus response: %w", err)
			}
		}
		return nil
	}
	return lastErr
}

func (s *MilvusSink) UpsertBatch(ctx context.Context, _ string, batch []batcher.QuantizedRecord) error {
	for col, recs := range groupByCollection(batch) {
		data := make([]map[string]any, len(recs))
		for i, r := range recs {
			data[i] = map[string]any{
				"id":       r.DocID,
				"shard_id": r.ShardID,
				"vector":   r.VectorSQ8.Dequantize(),
				"metadata": r.Metadata,
			}
		}
		body := map[string]any{
			"collectionName": col,
			"data":           data,
		}
		if err := s.doJSON(ctx, "/v2/vectordb/entities/upsert", body, nil); err != nil {
			return err
		}
	}
	return nil
}

func (s *MilvusSink) SwapAlias(ctx context.Context, aliasName, targetCollection string) error {
	body := map[string]any{
		"aliasName":      aliasName,
		"collectionName": targetCollection,
	}
	return s.doJSON(ctx, "/v2/vectordb/aliases/alter", body, nil)
}

func (s *MilvusSink) Search(ctx context.Context, collection string, query quant.SQ8Vector, k int) ([]quant.ScoredHit, error) {
	if k <= 0 {
		k = 5
	}
	var res struct {
		Data []struct {
			ID       any     `json:"id"`
			Distance float64 `json:"distance"`
		} `json:"data"`
	}
	body := map[string]any{
		"collectionName": collection,
		"data":           [][]float32{query.Dequantize()},
		"limit":          k,
		"outputFields":   []string{"id"},
	}
	if err := s.doJSON(ctx, "/v2/vectordb/entities/search", body, &res); err != nil {
		return nil, err
	}
	hits := make([]quant.ScoredHit, len(res.Data))
	for i, item := range res.Data {
		hits[i] = quant.ScoredHit{
			DocID: fmt.Sprint(item.ID),
			Score: item.Distance,
		}
	}
	return hits, nil
}

func (s *MilvusSink) Close() error { return nil }
