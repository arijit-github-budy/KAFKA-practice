const { Kafka } = require("kafkajs");

const kafkaConfig = new Kafka({
    clientId: "order-consumer-DLQ-retry",
    brokers: ["localhost:9093"]
});

const producer = kafkaConfig.producer();

const consumer = kafkaConfig.consumer({
    groupId: "order-processing-DlQ-retry",
    sessionTimeout: 30000,
    heartbeatInterval: 3000
});

const MAX_RETRY = 2;
const RETRY_DELAY_MS = 5000;


const processOrder = async (order) => {
    console.log("➡️ Starting order processing:", order);

    // simulate async work (DB / API call)
    await new Promise((resolve) => setTimeout(resolve, 1000));

    // simulate random failure
    if (Math.random() < 0.3) {
        throw new Error("❌ DB error while saving order");
    }

    console.log("✅ Order processed successfully:", order);
};

async function commitOffsets(topic, partition, offset) {
    await consumer.commitOffsets([
        {
            topic,
            partition,
            offset: (Number(offset) + 1).toString()
        }
    ])
}


async function run() {
    try {
        await producer.connect();
        await consumer.connect();

        await consumer.subscribe({
            topics: ['orders', 'orders-retry'],
            fromBeginning: true
        });

        console.log("🚀 Consumer started");

        await consumer.run({
            autoCommit: false,
            partitionsConsumedConcurrently: 3, // Only used for heavy load processing and when multiple partition is there
            eachMessage: async ({ topic, partition, message, heartbeat, pause }) => {
                const value = message.value.toString();
                const payload = JSON.parse(value);
                const offset = message.offset;
                const messageKey = message.key;
                const retryCount = message.headers?.retryCount ? parseInt(message.headers?.retryCount, 10) : 0;

                console.log("correlation-id", message.headers?.['correlation-id']);

                try {
                    // Delay only for retry topic
                    if (topic == "orders-retry") {
                        console.log("⏳ Retry delay...");
                        await Promise.resolve((r) => setTimeout(r, RETRY_DELAY_MS));
                    }

                    await processOrder(payload);

                    await commitOffsets(topic, partition, offset);

                    await heartbeat();
                } catch (error) {
                    console.error(`❌ Failed (retryCount=${retryCount}):`, error.message, retryCount, MAX_RETRY);

                    if (retryCount < MAX_RETRY) {
                        // 🔁 SEND TO RETRY TOPIC
                        await producer.send({
                            topic: "orders-retry",
                            messages: [
                                {
                                    key: messageKey,
                                    value,
                                    headers: {
                                        retryCount: Buffer.from(String(retryCount + 1)),
                                        originalTopic: Buffer.from(topic),
                                        error: Buffer.from(error.message)
                                    }
                                }
                            ],
                            acks: -1
                        })

                        console.log("🔁 Sent to retry topic");
                    } else {
                        // ☠️ SEND TO DLQ
                        await producer.send({
                            topic: "orders-dlq",
                            messages: [
                                {
                                    key: messageKey,
                                    value,
                                    headers: {
                                        retryCount: Buffer.from(String(retryCount)),
                                        finalError: Buffer.from(error.message)
                                    }
                                }
                            ],
                            acks: -1
                        })

                        console.log("☠️ Sent to DLQ");
                    }

                    // ⚠️ ALWAYS COMMIT AFTER HANDLING FAILURE
                    await commitOffsets(topic, partition, message.offset);
                }
            }
        })
    } catch (error) {
        console.error("Error came from consumer section: ", error);
    }
}

run();