const { Kafka } = require("kafkajs");

const kafkaConfig = new Kafka({
    clientId: "order-DQL-consumers-handlings",
    brokers: ["localhost:9093"]
});

const consumer = kafkaConfig.consumer({
    groupId: "DLQ-consumer-handlings"
});

async function run() {
    try {
        await consumer.connect();

        await consumer.subscribe({
            topic: "orders-dlq",
            fromBeginning: true
        });

        await consumer.run({
            autoCommit: true,
            eachMessage: async ({ topic, partition, message, heartbeat, pause }) => {
                console.log("DLQ MESSAGE ↓↓↓");
                console.log("Topic: ", topic);
                console.log("Partition: ", partition);
                console.log("Value: ", message.value.toString());
                console.log("RetryCount: ", message.headers.retryCount.toString());
                console.log("Error: ", message.headers.finalError.toString());
                console.log("--------------------------");

                // // ✅ VERY IMPORTANT — COMMIT OFFSET
                await consumer.commitOffsets([
                    {
                        topic,
                        partition,
                        offset: (Number(message.offset) + 1).toString(),
                    },
                ]);
            }
        })
    } catch (error) {
        console.error("Error came from retry DQL consumer handlings", error);
    }
}

run();


