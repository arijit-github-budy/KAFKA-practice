/* 
CONSUMER — THE ULTIMATE CONSUMER

✅ Concepts used:

1. manual commit
2. eachBatch
3. eachBatchAutoResolve = false
4. partitionsConsumedConcurrently
5. pLimit (backpressure)
6. retry topic
7. DLQ
8. headers usage
9. heartbeat
10.graceful error handling
*/

const { Kafka } = require("kafkajs");

const kafkaConfig = new Kafka({
    clientId: "order-consumer-performance",
    brokers: ["localhost:9093"]
});

const producer = kafkaConfig.producer();
const consumer = kafkaConfig.consumer({
    groupId: "orders-processing-performance-group",
    sessionTimeout: 30000,
    heartbeatInterval: 3000
});

const MAX_RETRY = 3;

async function processOrder(order) {
    // ❌ simulate random failure
    if (Math.random() < 0.3) {
        throw new Error("Random processing failure");
    }

    console.log("✅ Processed order:", order.orderId);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function run() {
    try {
        await producer.connect();
        await consumer.connect();

        // 📌 fromBeginning: true sirf
        // local testing ke liye use karo
        // replay jobs ke liye use karo
        // debugging ke liye use karo

        await consumer.subscribe({
            topic: "orders-performance",
            fromBeginning: false  // ⚠️ Production mein false karo - har restart pe purane messages process nahi honge
        });

        await consumer.subscribe({
            topic: "orders-performance-retry",
            fromBeginning: false  // ⚠️ Production mein false karo
        });

        console.log("🚀 Consumer started");

        await consumer.run({
            // Ordering maintain karne ke liye sequential processing
            // partitionsConsumedConcurrently: 3,  // ❌ Multiple partitions concurrently = ordering break
            partitionsConsumedConcurrently: 1,  // ✅ Sequential per partition = ordering maintain

            eachBatchAutoResolve: false,
            eachBatch: async ({ batch, resolveOffset, heartbeat, commitOffsetsIfNecessary }) => {
                console.log(
                    `📦 BATCH START | topic=${batch.topic} | partition=${batch.partition} | | Length=${batch.messages.length}` +
                    `firstOffset=${batch.messages[0]?.offset} | ` +
                    `lastOffset=${batch.messages[batch.messages.length - 1]?.offset}`
                );

                // 🔑 KEY FIX: Sequential processing for ordering
                // Promise.all() parallel processing karta hai - ordering break hoti hai
                // Sequential processing = ordering maintain

                // Option 1: Sequential processing (perfect ordering, slower)
                for (const message of batch.messages) {
                    console.log(
                        `➡️ PROCESS | partition=${batch.partition} | offset=${message.offset} | orderId=${message.headers?.['order-id']}`
                    );
                    const value = JSON.parse(message.value.toString());
                    // Headers Buffer format mein hote hain, isliye toString() karna padta hai
                    const retryCountHeader = message.headers?.['retry-count'];
                    const retryCount = retryCountHeader ? parseInt(retryCountHeader.toString(), 10) : 0;

                    try {
                        await processOrder(value);

                        // 🐢 SLOW DOWN HERE (important)
                        await sleep(1000); // 1 second per message

                        // ✔️ pencil se tick | RAM marker in memory
                        resolveOffset(message.offset); // It will localy resolve offset not permanent resolve in kafka server
                    } catch (error) {
                        console.log(`❌ Failed over ${value.orderId}, retry=${retryCount}`);

                        if (retryCount < MAX_RETRY) {
                            // 🔁 SEND TO RETRY

                            try {
                                // Need some delay to process retry
                                const delay = Math.pow(2, retryCount) * 1000;
                                await sleep(delay);

                                await producer.send({
                                    topic: "orders-performance-retry",
                                    messages: [
                                        {
                                            key: message.key,
                                            value: message.value,
                                            headers: {
                                                ...message.headers,
                                                "retry-count": Buffer.from(String(Number(retryCount) + 1)),
                                                "last-error": Buffer.from(error.message)
                                            }
                                        }
                                    ]
                                });
                                console.log(`🔄 Sent to retry topic: order ${value.orderId}, retry=${retryCount + 1}`);
                            } catch (sendError) {
                                console.error(`❌ Failed to send to retry topic for order ${value.orderId}:`, sendError);
                                // Agar retry topic send fail ho, to DLQ mein bhej do
                                throw new Error(`Retry send failed: ${sendError.message}`);
                            }
                        } else {
                            // ☠️ SEND TO DLQ
                            try {
                                // ✅ Production DLQ must:
                                // - DB table
                                // - S3 / Blob
                                // - Elasticsearch
                                // - Alerting (Slack / PagerDuty)

                                await producer.send({
                                    topic: "orders-performance-DLQ",
                                    messages: [
                                        {
                                            key: message.key,
                                            value: message.value,
                                            headers: {
                                                ...message.headers,
                                                "final-error": Buffer.from(error.message)
                                            }
                                        }
                                    ]
                                });
                                console.log(`☠️ Sent to DLQ: order ${value.orderId}`);
                            } catch (dlqError) {
                                console.error(`❌ CRITICAL: Failed to send to DLQ for order ${value.orderId}:`, dlqError);
                                // DLQ fail ho gaya to yeh bahut serious hai - log karo aur alert karo
                                // Production mein yahan alerting system lagao (e.g., Sentry, PagerDuty)
                            }
                        }

                        resolveOffset(message.offset); //✔️ pencil se tick | RAM marker in memory
                    }

                    await heartbeat(); // 🫀 rebalance safe
                }

                await commitOffsetsIfNecessary(); //exam paper submit 📝  Kafka broker updated
            }
        })

    } catch (error) {
        console.error("Error came from performance consumer: ", error);
    } finally {
        // Graceful shutdown handling
        process.on('SIGINT', async () => {
            console.log('\n🛑 Shutting down gracefully...');
            try {
                await consumer.disconnect();
                await producer.disconnect();
                console.log('✅ Disconnected successfully');
                process.exit(0);
            } catch (err) {
                console.error('❌ Error during shutdown:', err);
                process.exit(1);
            }
        });

        process.on('SIGTERM', async () => {
            console.log('\n🛑 Shutting down gracefully...');
            try {
                await consumer.disconnect();
                await producer.disconnect();
                console.log('✅ Disconnected successfully');
                process.exit(0);
            } catch (err) {
                console.error('❌ Error during shutdown:', err);
                process.exit(1);
            }
        });
    }
}

run().catch(async (error) => {
    console.error("Fatal error in consumer:", error);
    try {
        await consumer.disconnect();
        await producer.disconnect();
    } catch (disconnectError) {
        console.error("Error during disconnect:", disconnectError);
    }
    process.exit(1);
});

