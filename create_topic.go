// create_topic.go
// 用于创建Kafka的Topic
package main

import (
	"context"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	// 连接到 broker（单节点用 localhost:9092）
	broker := "localhost:9092"
	topic := "chat"  
	partitions := 3  // topic被分成3个格子，可以让3个消费者并行读取
	replication := 1 // 单机开发环境只能是 1， 代表每个分区只有1个leader，没有follower

	// 1.连接kafka的broker
	conn, err := kafka.Dial("tcp", broker)
	if err != nil {
		log.Fatal("dial broker:", err)
	}
	defer conn.Close()

	// 设置超时
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	// 2.创建Topic相关配置
	err = conn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: replication,
	})
	if err != nil {
		log.Fatal("create topic:", err)
	}

	log.Println("topic created:", topic)
	_ = conn.Close()

	
	// 验证一下能列出
	conn2, _ := kafka.DialContext(context.Background(), "tcp", broker)
	defer conn2.Close()
	tps, _ := conn2.ReadPartitions()
	for _, p := range tps {
		if p.Topic == topic {
			log.Printf("topic=%s partition=%d leader=%v\n", p.Topic, p.ID, p.Leader)
		}
	}
}

