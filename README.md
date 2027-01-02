# vectorgate

[![CI](https://github.com/nik-syse/vectorgate/actions/workflows/ci.yml/badge.svg)](https://github.com/nik-syse/vectorgate/actions)
[![Go 1.24](https://img.shields.io/badge/Go-1.24-00ADD8.svg)](https://go.dev/)
[![Vector DB: Milvus & Qdrant](https://img.shields.io/badge/Vector_DB-Milvus%20%7C%20Qdrant-00A1EA.svg)](https://milvus.io/)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-green.svg)](LICENSE)

**`vectorgate`** is a Go 1.24 **vector ingestion & micro-batch coalescing pipeline** with pluggable **WAL**, **Qdrant REST**, and **Milvus v2 REST** sinks, optional **Kafka / Redpanda consumption (`franz-go`)**, **SQ8 scalar INT8 quantization**, **consistent-hash shard routing**, **idempotent deduplication**, and **downstream-checked blue/green alias hot-swapping**.

---

## Architecture

```mermaid
flowchart LR
    Kafka["Kafka / Redpanda (franz-go) + HTTP /v1/upsert"] --> Dedup["Bounded Idempotency Filter"]
    Dedup --> SQ8["L2 Normalize + SQ8 INT8 Quantizer"]
    SQ8 --> Alias["Atomic Blue/Green Alias Router (syncs downstream first)"]
    Alias --> Ring["FNV-1a Virtual-Node Consistent Hash Ring"]
    Ring --> Batch["Partitioned Worker Micro-Batch Coalescer"]
    Batch --> DB["internal/sink: WAL | Qdrant REST | Milvus v2 REST"]
```

### Real Downstream Sinks (`internal/sink`)
- **`wal` (default):** Persists every flushed SQ8 batch to an IEEE CRC32 binary WAL (`internal/wal`), replays durable entries on startup, and serves `POST /v1/search` via zero-dequantization `quant.TopKSQ8`.
- **`qdrant`:** Writes points via `PUT /collections/{name}/points`, executes atomic delete+create alias swaps via `POST /collections/aliases`, and queries `POST /collections/{name}/points/search` with retry/backoff and optional `api-key`.
- **`milvus`:** Upserts via `POST /v2/vectordb/entities/upsert`, alters aliases via `POST /v2/vectordb/aliases/alter`, and searches via `POST /v2/vectordb/entities/search` with optional bearer token.
- `/v1/alias/swap` executes `vecSink.SwapAlias(...)` **first** and returns `502 Bad Gateway` on downstream failure instead of flipping the in-memory pointer blindly.
- Failed batch flushes increment `vectorgate_sink_errors_total` instead of miscounting dropped documents as ingested.

---

## Benchmarks

Measured with Go on AMD Ryzen 9 5900HX (`go test -bench=. -benchmem ./internal/quant ./internal/wal`):

| Benchmark | Latency / Vector | Throughput (1 Thread) | Heap / Op | Allocs / Op | Cosine Fidelity |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`BenchmarkQuantizeSQ8_1024d-16`** | **`2.86 µs/op`** | **~349,500 vecs/sec** | **`1,024 B/op`** | **`1 allocs/op`** | **`> 0.998`** (`4x` compression) |
| **`BenchmarkApproximateCosineSQ8_1024d-16`** | **`1.36 µs/op`** | **~735,300 sims/sec** | **`0 B/op`** | **`0 allocs/op`** | **`< 0.01`** vs FP32 |
| **`BenchmarkWALAppend_1024d-16`** *(CRC32-framed binary WAL)* | **`30.73 µs/op`** | **~32,500 appends/sec** | `8,275 B/op` | `3 allocs/op` | Exact `IEEE CRC32` |

## Quickstart

```bash
# Verify & benchmark
go vet ./...
go test -race -v ./...
go test -bench=. -benchmem ./internal/quant ./internal/wal

# Durable local WAL + SQ8 Top-K search
go run ./cmd/vectorgate -sink wal -wal-path vectorgate.wal -listen :8098

# Qdrant REST backend + Kafka ingestion
go run ./cmd/vectorgate -sink qdrant -qdrant-url http://localhost:6333 \
  -kafka-brokers localhost:9092 -kafka-topic doc-embeddings

# Milvus v2 REST backend
go run ./cmd/vectorgate -sink milvus -milvus-url http://localhost:19530
```

## License

Apache-2.0 - Copyright © 2026-2027 Anik Barai.
