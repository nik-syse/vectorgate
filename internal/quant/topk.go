package quant

import "slices"

// Candidate pairs a document identifier with its quantized SQ8 embedding.
type Candidate struct {
	DocID  string
	Vector SQ8Vector
}

// ScoredHit holds a nearest-neighbor probe result sorted by descending cosine similarity.
type ScoredHit struct {
	DocID string
	Score float64
}

// TopKSQ8 performs an exact zero-dequantization Top-K cosine scan over SQ8 embeddings
// (used for pre-cutover blue/green canary validation against target vector indices).
func TopKSQ8(query SQ8Vector, corpus []Candidate, k int) []ScoredHit {
	if k <= 0 || len(corpus) == 0 {
		return nil
	}
	if k > len(corpus) {
		k = len(corpus)
	}

	hits := make([]ScoredHit, 0, k+1)
	for _, cand := range corpus {
		score := ApproximateCosineSQ8(query, cand.Vector)
		if len(hits) == k && score <= hits[k-1].Score {
			continue
		}
		hits = append(hits, ScoredHit{DocID: cand.DocID, Score: score})
		slices.SortFunc(hits, func(a, b ScoredHit) int {
			if a.Score > b.Score {
				return -1
			}
			if a.Score < b.Score {
				return 1
			}
			return 0
		})
		if len(hits) > k {
			hits = hits[:k]
		}
	}
	return hits
}
