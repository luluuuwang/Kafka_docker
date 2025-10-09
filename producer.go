// producer.go
// 初始化kafka的writer的连接与发送策略，利用w.WriteMessages发送数据
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	w := &kafka.Writer{  // 初始化kafka的writer的连接与发送策略
		Addr:         kafka.TCP("localhost:9092"),  // 连接到kafka
		Topic:        "chat",  // 连接到topic
		Balancer:     &kafka.Hash{}, // 用 Key 的hash决定分区（相同 key 去同一分区）
		RequiredAcks: kafka.RequireAll, // 等所有副本确认—更安全
		Async:        false,            // 同步发送便于看到错误
	}

	defer w.Close()

	ctx := context.Background()

	// 发送消息，循环十条
	for i := 0; i < 10; i++ {
		key := []byte(fmt.Sprintf("room-%d", i))       // 相同 key → 分区内有序
		val := []byte(fmt.Sprintf("msg-%d", i))    // 消息体
		err := w.WriteMessages(ctx, kafka.Message{
			Key:   key,
			Value: val,
			Time:  time.Now(),
			Headers: []kafka.Header{
				{Key: "sender", Value: []byte("u1001")},
			},
		})
		if err != nil {
			log.Fatal("write:", err)
		}
		log.Println("sent", string(val))
	}

	log.Println("producer done")
}
