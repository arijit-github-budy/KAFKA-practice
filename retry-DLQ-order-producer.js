const { Kafka, Partitioners, CompressionTypes } = require("kafkajs");

const kafkaConflig = new Kafka({
    clientId: "order-producer-DLQ-retry",
    brokers: ["localhost:9093"],
    connectionTimeout: 3000,
    requestTimeout: 25000
});

const producer = kafkaConflig.producer({
    createPartitioner: Partitioners.LegacyPartitioner
});

async function run() {
    try {
        await producer.connect();


        for (let i = 1; i <= 40; i++) {
            await producer.send({
                topic: "orders",
                // compression: CompressionTypes.Snappy, // Send messages by compressed, only used for throughput
                messages: [
                    {
                        key: "order-123",
                        value: JSON.stringify({
                            orderId: 123 + i,
                            amount: 500 + i,
                            timestamp: Date.now().toString()
                        }),
                        // Meta data
                        headers: {
                            "correlation-id": Buffer.from(crypto.randomUUID()),
                            "system-id": Buffer.from("order-service"),
                            "event-version": Buffer.from("1"),
                            retryCount: Buffer.from("0")
                        }
                    }
                ],
                //-1 = all insync replicas must acknowledge including leader (default)
                // 0 = no acknowledgments
                // 1 = only waits for the leader to acknowledge
                acks: -1
            });

            console.log(`Sent: Order step ${i}`);
        }

        console.log("✅ Order event sent");

        await producer.disconnect();

    } catch (error) {
        console.error("Error from producer section", error);
        await producer.disconnect();
    }
}

run();