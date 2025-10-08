跑通顺序

起 Kafka（docker compose up -d）。

go run create_topic.go。

先跑 go run consumer.go（看到它在等）。

再跑 go run producer.go（消费者打印收到的消息）。

多开几个 consumer.go 看分区分配。