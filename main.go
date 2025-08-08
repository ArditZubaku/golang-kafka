package main

import (
	"fmt"
	"log"
	"os"
	"time"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

const (
	TOPIC            = "test-topic"
	MIN_COMMIT_COUNT = 100
)

type OrderProducer struct {
	producer   *kafka.Producer
	topic      string
	deliveryCh chan kafka.Event
}

func NewOrderProducer(p *kafka.Producer, topic string) *OrderProducer {
	return &OrderProducer{
		producer:   p,
		topic:      topic,
		deliveryCh: make(chan kafka.Event, 10000),
	}
}

func (op *OrderProducer) produceOrder(orderType string, size int) error {
	var (
		format  = fmt.Sprintf("%s - %d", orderType, size)
		payload = []byte(format)
	)

	err := op.producer.Produce(
		&kafka.Message{
			TopicPartition: kafka.TopicPartition{
				Topic:     &op.topic,
				Partition: kafka.PartitionAny,
			},
			Value: payload,
			// Key:   []byte("test-key"),
		},
		op.deliveryCh,
	)

	if err != nil {
		return err
	}

	e := <-op.deliveryCh
	fmt.Printf("Produced %+v\n", e)
	return nil
}

func main() {
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",
		"client.id":         "myProducer",
		"acks":              "all",
	})

	if err != nil {
		fmt.Printf("Failed to create producer: %s\n", err)
		os.Exit(1)
	}

	op := NewOrderProducer(p, "test-topic")

	for i := range 1_000 {
		if err := op.produceOrder("market", i+1); err != nil {
			log.Fatal(err)
		}

		time.Sleep(time.Second * 2)
	}
}
