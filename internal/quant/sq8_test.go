package quant

import (
	"math/rand"
	"testing"
)

func TestQuantizeSQ8_PreservesOver998CosineSimilarity(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	vec := make([]float32, 1024)
	for i := range vec {
		vec[i] = float32(rng.NormFloat64())
	}
	NormalizeL2(vec)

	sq8 := QuantizeSQ8(vec)
	if len(sq8.Data) != 1024 {
		t.Fatalf("expected 1024 int8 elements, got %d", len(sq8.Data))
	}
	recon := sq8.Dequantize()
	cos := CosineSimilarity(vec, recon)
	if cos < 0.998 {
		t.Fatalf("expected >0.998 cosine similarity, got %.6f", cos)
	}
}

func BenchmarkQuantizeSQ8_1024d(b *testing.B) {
	rng := rand.New(rand.NewSource(7))
	vec := make([]float32, 1024)
	for i := range vec {
		vec[i] = float32(rng.NormFloat64())
	}
	NormalizeL2(vec)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = QuantizeSQ8(vec)
	}
}
