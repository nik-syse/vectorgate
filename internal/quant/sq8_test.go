package quant

import (
	"math"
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

func TestApproximateCosineSQ8_MatchesFP32WithinTolerance(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	a := make([]float32, 1024)
	b := make([]float32, 1024)
	for i := range a {
		a[i] = float32(rng.NormFloat64())
		b[i] = 0.65*a[i] + 0.35*float32(rng.NormFloat64())
	}
	NormalizeL2(a)
	NormalizeL2(b)

	exact := CosineSimilarity(a, b)
	approx := ApproximateCosineSQ8(QuantizeSQ8(a), QuantizeSQ8(b))
	if diff := math.Abs(approx - exact); diff >= 0.01 {
		t.Fatalf("expected |approx-exact| < 0.01, got exact=%.6f approx=%.6f (diff=%.6f)", exact, approx, diff)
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

func BenchmarkApproximateCosineSQ8_1024d(b *testing.B) {
	rng := rand.New(rand.NewSource(11))
	v1 := make([]float32, 1024)
	v2 := make([]float32, 1024)
	for i := range v1 {
		v1[i] = float32(rng.NormFloat64())
		v2[i] = float32(rng.NormFloat64())
	}
	q1 := QuantizeSQ8(NormalizeL2(v1))
	q2 := QuantizeSQ8(NormalizeL2(v2))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = ApproximateCosineSQ8(q1, q2)
	}
}
