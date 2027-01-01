package quant

import "testing"

func TestTopKSQ8_ReturnsExactDescendingOrder(t *testing.T) {
	q := QuantizeSQ8(NormalizeL2([]float32{1, 0, 0, 0}))
	corpus := []Candidate{
		{DocID: "orth", Vector: QuantizeSQ8(NormalizeL2([]float32{0, 1, 0, 0}))},
		{DocID: "mid", Vector: QuantizeSQ8(NormalizeL2([]float32{0.6, 0.8, 0, 0}))},
		{DocID: "best", Vector: QuantizeSQ8(NormalizeL2([]float32{0.99, 0.1, 0, 0}))},
		{DocID: "neg", Vector: QuantizeSQ8(NormalizeL2([]float32{-1, 0, 0, 0}))},
	}

	hits := TopKSQ8(q, corpus, 3)
	if len(hits) != 3 {
		t.Fatalf("expected 3 hits, got %d", len(hits))
	}
	want := []string{"best", "mid", "orth"}
	for i, id := range want {
		if hits[i].DocID != id {
			t.Fatalf("rank %d: expected %q, got %q (hits=%+v)", i, id, hits[i].DocID, hits)
		}
	}
}
