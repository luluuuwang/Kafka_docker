// consumer.go
// 配置consumer的ReaderConfig
package main

import (
	"context"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{"localhost:9092"},
		Topic:          "chat",
		GroupID:        "chat-consumer-group-1", // 同组内，同一分区只会分配给一个consumer
		StartOffset:    kafka.FirstOffset,       // 第一次没位点时从头开始（生产上多用 LastOffset）
		MinBytes:       1,                       // 一次 fetch 的下限
		MaxBytes:       10e6,                    // 一次 fetch 的上限
		MaxWait:        500 * time.Millisecond,  // 拉取不够多时，最多等待这么久就返回
		CommitInterval: time.Second, // 每秒提交一次位点（at-least-once）
	})
	defer r.Close()

	ctx := context.Background()
	for {
		m, err := r.ReadMessage(ctx)  // 阻塞式拉取
		if err != nil {
			log.Fatal("read:", err)
		}
		log.Printf("partition=%d offset=%d key=%s val=%s headers=%v\n",
			m.Partition, m.Offset, string(m.Key), string(m.Value), m.Headers)
	}
}
