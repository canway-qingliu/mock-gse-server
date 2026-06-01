package kafkasink

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"

	"gse-server/internal/config"
)

type Sink struct {
	writer *kafka.Writer
	topic  string
}

func New(cfg *config.KafkaConfig) *Sink {
	return &Sink{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(cfg.Brokers...),
			Topic:        cfg.Topic,
			Balancer:     &kafka.Hash{},
			BatchTimeout: 100 * time.Millisecond,
			RequiredAcks: kafka.RequireOne,
			Async:        false,
		},
		topic: cfg.Topic,
	}
}

func (s *Sink) Close() error {
	if s.writer != nil {
		return s.writer.Close()
	}
	return nil
}

// Publish sends one Kafka record per decoded message. Key uses gseindex
// when present (for consistent partitioning), else a timestamp.
func (s *Sink) Publish(ctx context.Context, rawJSON string) error {
	var v map[string]any
	if err := json.Unmarshal([]byte(rawJSON), &v); err != nil {
		return s.write(ctx, []byte(rawJSON), nowKey())
	}

	key := nowKey()
	if idx, ok := v["gseindex"]; ok {
		key = []byte(fmt.Sprintf("%v", idx))
	} else if host, ok := v["hostname"]; ok {
		key = []byte(fmt.Sprintf("%v", host))
	}

	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return s.write(ctx, body, key)
}

func (s *Sink) write(ctx context.Context, value, key []byte) error {
	if err := s.writer.WriteMessages(ctx, kafka.Message{Key: key, Value: value}); err != nil {
		slog.Error("kafka write failed", "err", err, "topic", s.topic)
		return err
	}
	slog.Info("kafka message sent", "topic", s.topic, "key", string(key), "bytes", len(value))
	return nil
}

func nowKey() []byte {
	return []byte(time.Now().Format(time.RFC3339Nano))
}
