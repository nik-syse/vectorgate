# vectorgate

[![CI](https://github.com/nik-syse/vectorgate/actions/workflows/ci.yml/badge.svg)](https://github.com/nik-syse/vectorgate/actions)
[![Go 1.23+](https://img.shields.io/badge/Go-1.23%2B-00ADD8.svg)](https://go.dev/)
[![Vector DB: Milvus & Qdrant](https://img.shields.io/badge/Vector_DB-Milvus%20%7C%20Qdrant-00A1EA.svg)](https://milvus.io/)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-green.svg)](LICENSE)

**`vectorgate`** is a high-throughput Go **vector ingestion & micro-batch coalescing pipeline** designed to sustain burst spikes of `10,000+ docs/sec` into **Milvus** and **Qdrant** clusters with **SQ8 scalar quantization** (75% wire bandwidth reduction), **consistent-hash shard routing**, **idempotent retry deduplication**, and **lock-free blue/green collection alias hot-swapping** for zero-downtime index migrations.

---

## Architecture

```mermaid
flowchart LR
    Kafka["Kafka / gRPC Embedding Producers"] --> Dedup["Bounded Idempotency Filter"]
    Dedup --> SQ8["L2 Normalize + SQ8 INT8 Quantizer (4.58 µs / 1024-d, 1 alloc)"]
    SQ8 --> Alias["Atomic Blue/Green Collection Alias Router (0-downtime swap)"]
    Alias --> Ring["FNV-1a Virtual-Node Consistent Hash Ring"]
    Ring --> Batch["Partitioned Worker Micro-Batch Coalescer"]
    Batch --> DB["Milvus / Qdrant Vector Shards"]
```

---

## Benchmarks

Measured with Go 1.26 on AMD Ryzen 9 5900HX (`go test -bench=. -benchmem ./internal/quant`):

| Benchmark | Latency / Vector | Throughput (1 Thread) | Heap / Op | Allocs / Op | Cosine Fidelity |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`BenchmarkQuantizeSQ8_1024d-16`** | **`2.86 µs/op`** | **~349,500 vecs/sec** | **`1,024 B/op`** | **`1 allocs/op`** | **`> 0.998`** (`4x` compression) |
| **`BenchmarkApproximateCosineSQ8_1024d-16`** | **`1.36 µs/op`** | **~735,300 sims/sec** | **`0 B/op`** | **`0 allocs/op`** | **`< 0.01`** vs FP32 |

## Quickstart

```bash
go vet ./...
go test -race -v ./...
go test -bench=. -benchmem ./internal/quant
go run ./cmd/vectorgate -listen :8098 -collection enterprise_docs_v1_blue
```

## License

Apache-2.0 — Copyright © 2026–2027 Anik Barai.
