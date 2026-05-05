package main

import (
	"context"
	"strings"

	"github.com/segmentio/kafka-go"
)

// kafkaProducer wraps a segmentio/kafka-go Writer with the small
// surface area we actually need: construct, publish one record, close.
// Keeping the wrapper means we can swap the underlying client later
// (e.g. confluent-kafka-go for richer features) without touching call
// sites in main.go.
type kafkaProducer struct {
	writer *kafka.Writer
}

// newKafkaProducer builds a producer for the given bootstrap servers
// and topic. The bootstrap argument may be a comma-separated list
// ("kafka-0:9092,kafka-1:9092"); it falls back to "kafka:9092" when
// empty so local dev defaults to the in-cluster Service name.
//
// Configuration choices:
//   - Balancer: Hash — partition assignment is derived from the
//     message key, so all events sharing the same dedup key land on
//     the same partition and stay ordered relative to each other.
//   - RequiredAcks: One — the partition leader must acknowledge before
//     WriteMessages returns. Higher durability than fire-and-forget,
//     without the latency penalty of waiting for the full ISR.
//   - Async: false — WriteMessages blocks until ack/error so we can
//     log publish failures inline, not on an out-of-band callback.
func newKafkaProducer(bootstrap, topic string) *kafkaProducer {
	if bootstrap == "" {
		bootstrap = "kafka:9092"
	}
	writer := &kafka.Writer{
		Addr:         kafka.TCP(strings.Split(bootstrap, ",")...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireOne,
		Async:        false,
	}
	return &kafkaProducer{writer: writer}
}

// Publish sends a single record. The key is used both for partition
// routing (via the Hash balancer) and for log correlation. Pass the
// dedup key as the message key so equivalent events stay co-located
// in the topic and consumers can reason about ordering on a per-key
// basis.
func (producer *kafkaProducer) Publish(ctx context.Context, key string, value []byte) error {
	return producer.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(key),
		Value: value,
	})
}

// Close flushes any in-flight buffered writes and tears down the
// underlying network connections. Always call via defer in main so
// we don't drop messages on shutdown.
func (producer *kafkaProducer) Close() error {
	return producer.writer.Close()
}
