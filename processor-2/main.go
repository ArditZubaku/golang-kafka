package main

import (
	"fmt"
	"os"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

const MIN_COMMIT_COUNT = 100
const TOPIC = "test-topic"

func main() {
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",
		"group.id":          "p2",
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
			fmt.Printf("Processor-2 | order: %s\n", string(e.Value))

		case kafka.PartitionEOF:
			fmt.Printf("Reached %v\n", e)
		case kafka.Error:
			fmt.Fprintf(os.Stderr, "Error: %v\n", e)
		}
	}
}
