package kafka

import (
	"context"
	"encoding/json"
	"log"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader *kafkago.Reader
}

func NewConsumer(broker, topic, groupID string) *Consumer {
	r := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        []string{broker},
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
	})
	return &Consumer{reader: r}
}

func (c *Consumer) Read(ctx context.Context) (key string, value []byte, err error) {
	msg, err := c.reader.ReadMessage(ctx)
	if err != nil {
		return "", nil, err
	}
	return string(msg.Key), msg.Value, nil
}

func (c *Consumer) Decode(ctx context.Context, dest any) (string, error) {
	key, val, err := c.Read(ctx)
	if err != nil {
		return "", err
	}
	if err := json.Unmarshal(val, dest); err != nil {
		log.Printf("kafka decode error: %v", err)
		return key, err
	}
	return key, nil
}

func (c *Consumer) Close() {
	c.reader.Close()
}
