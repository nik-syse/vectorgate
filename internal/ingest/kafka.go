// Package ingest provides real Kafka / Redpanda consumer integration via franz-go.
package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/nik-syse/vectorgate/internal/batcher"
	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaConfig configures a franz-go consumer group feeding vectorgate's ingestion pipeline.
type KafkaConfig struct {
	Brokers []string
	Topic   string
	Group   string
}

// RunKafkaConsumer consumes JSON-encoded DocRecord messages from Kafka/Redpanda until ctx ends.
func RunKafkaConsumer(ctx context.Context, cfg KafkaConfig, pipe *batcher.Pipeline) error {
	if len(cfg.Brokers) == 0 || cfg.Topic == "" {
		return fmt.Errorf("kafka brokers and topic are required")
	}
	if cfg.Group == "" {
		cfg.Group = "vectorgate-ingestor"
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
	)
	if err != nil {
		return fmt.Errorf("create franz-go client: %w", err)
	}
	defer client.Close()

	log.Printf("vectorgate kafka consumer started brokers=%v topic=%s group=%s", cfg.Brokers, cfg.Topic, cfg.Group)
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				log.Printf("vectorgate kafka fetch error topic=%s partition=%d: %v", fe.Topic, fe.Partition, fe.Err)
			}
			continue
		}
		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			var doc batcher.DocRecord
			if err := json.Unmarshal(rec.Value, &doc); err != nil {
				log.Printf("vectorgate kafka skip invalid json offset=%d: %v", rec.Offset, err)
				continue
			}
			if _, err := pipe.Submit(ctx, doc); err != nil && ctx.Err() == nil {
				log.Printf("vectorgate kafka submit error doc=%s: %v", doc.DocID, err)
			}
		}
	}
}
