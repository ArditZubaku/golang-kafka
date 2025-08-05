package main

import (
	"fmt"
	"os"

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
		},
		op.deliveryCh,
	)

	if err != nil {
		return err
	}

	e := <-op.deliveryCh
	fmt.Printf("Produced %+v", e)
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

	go func() {
		consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
			"bootstrap.servers": "localhost:9092",
			"group.id":          "foo",
			"auto.offset.reset": "smallest",
		})

		if err != nil {
			fmt.Printf("Failed to consume: %s\n", err)
			os.Exit(1)
		}

		err = consumer.Subscribe(TOPIC, nil)
		if err != nil {
			fmt.Printf("Failed to subscribe: %s\n", err)
			os.Exit(1)
		}

		msgCount := 0
		for {
			ev := consumer.Poll(100)
			switch e := ev.(type) {
			case *kafka.Message:
				msgCount += 1
				if msgCount%MIN_COMMIT_COUNT == 0 {
					consumer.Commit()
				}
				fmt.Printf("Consumed message from the queue %s: %s\n", e.TopicPartition, string(e.Value))

			case kafka.PartitionEOF:
				fmt.Printf("Reached %v\n", e)
			case kafka.Error:
				fmt.Fprintf(os.Stderr, "Error: %v\n", e)
			}
		}
	}()

	_ = NewOrderProducer(p, "test-topic")
}
