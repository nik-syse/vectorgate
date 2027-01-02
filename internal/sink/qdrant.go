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

// QdrantSink writes vectors, swaps collection aliases, and searches via Qdrant's REST API.
type QdrantSink struct {
	baseURL    string
	apiKey     string
	client     *http.Client
	maxRetries int
}

func NewQdrantSink(baseURL, apiKey string, timeout time.Duration) *QdrantSink {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &QdrantSink{
		baseURL:    strings.TrimRight(baseURL, "/"),
		apiKey:     apiKey,
		client:     &http.Client{Timeout: timeout},
		maxRetries: 2,
	}
}

func (s *QdrantSink) doJSON(ctx context.Context, method, path string, body any, out any) error {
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
		req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		if s.apiKey != "" {
			req.Header.Set("api-key", s.apiKey)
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
			lastErr = fmt.Errorf("qdrant %s %s returned %d: %s", method, path, resp.StatusCode, string(respBody))
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("qdrant %s %s returned %d: %s", method, path, resp.StatusCode, string(respBody))
		}
		if out != nil && len(respBody) > 0 {
			if err := json.Unmarshal(respBody, out); err != nil {
				return fmt.Errorf("decode qdrant response: %w", err)
			}
		}
		return nil
	}
	return lastErr
}

func (s *QdrantSink) UpsertBatch(ctx context.Context, _ string, batch []batcher.QuantizedRecord) error {
	for col, recs := range groupByCollection(batch) {
		points := make([]map[string]any, len(recs))
		for i, r := range recs {
			points[i] = map[string]any{
				"id":     stablePointID(r.DocID),
				"vector": r.VectorSQ8.Dequantize(),
				"payload": map[string]any{
					"doc_id":   r.DocID,
					"shard_id": r.ShardID,
					"metadata": r.Metadata,
				},
			}
		}
		path := fmt.Sprintf("/collections/%s/points?wait=false", col)
		if err := s.doJSON(ctx, http.MethodPut, path, map[string]any{"points": points}, nil); err != nil {
			return err
		}
	}
	return nil
}

func (s *QdrantSink) SwapAlias(ctx context.Context, aliasName, targetCollection string) error {
	body := map[string]any{
		"actions": []map[string]any{
			{
				"delete_alias": map[string]string{
					"alias_name": aliasName,
				},
			},
			{
				"create_alias": map[string]string{
					"collection_name": targetCollection,
					"alias_name":      aliasName,
				},
			},
		},
	}
	return s.doJSON(ctx, http.MethodPost, "/collections/aliases", body, nil)
}

func (s *QdrantSink) Search(ctx context.Context, collection string, query quant.SQ8Vector, k int) ([]quant.ScoredHit, error) {
	if k <= 0 {
		k = 5
	}
	var res struct {
		Result []struct {
			ID      any            `json:"id"`
			Score   float64        `json:"score"`
			Payload map[string]any `json:"payload"`
		} `json:"result"`
	}
	body := map[string]any{
		"vector":       query.Dequantize(),
		"limit":        k,
		"with_payload": true,
	}
	path := fmt.Sprintf("/collections/%s/points/search", collection)
	if err := s.doJSON(ctx, http.MethodPost, path, body, &res); err != nil {
		return nil, err
	}
	hits := make([]quant.ScoredHit, len(res.Result))
	for i, item := range res.Result {
		docID := fmt.Sprint(item.ID)
		if raw, ok := item.Payload["doc_id"].(string); ok && raw != "" {
			docID = raw
		}
		hits[i] = quant.ScoredHit{DocID: docID, Score: item.Score}
	}
	return hits, nil
}

func (s *QdrantSink) Close() error { return nil }
