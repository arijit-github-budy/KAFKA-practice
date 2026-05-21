const { Kafka } = require("kafkajs");

const kafkaConfig = new Kafka({
    clientId: "order-consumer-performance-DLQ",
    brokers: ["localhost:9093"]
});

const consumer = kafkaConfig.consumer({
    groupId: "order-consumer-performance-group-DLQ",
    sessionTimeout: 30000,
    heartbeatInterval: 3000
});

async function saveToDLQStore(record) {
  // 🔥 Replace with DB / S3 / Elasticsearch
  console.log("📦 Stored DLQ record", record.orderId);
}

async function run() {
    try {
        await consumer.connect();

        await consumer.subscribe({
            topic: "orders-performance-DLQ",
            fromBeginning: false
        });

        console.log("🚀 Consumer DLQ started");

        await consumer.run({
            autoCommit: false,
            eachMessage: async ({ topic, partition, message }) => {
                try {
                    console.log("--------- ☠️ DLQ MESSAGE ---------");
                    console.log("Value:", message.value.toString());
                    
                    // Headers Buffer format mein hote hain
                    const retryCount = message.headers["retry-count"]?.toString() || "N/A";
                    const finalError = message.headers["final-error"]?.toString() || "N/A";
                    
                    console.log("Retry Count:", retryCount);
                    console.log("Final Error:", finalError);
                    console.log("------------------------------------");

                    // Yahan aap DLQ messages ko store kar sakte ho (database, file, etc.)
                    // Ya alerting system ko notify kar sakte ho
                    await saveToDLQStore({
                        topic,
                        partition,
                        offset: message.offset,
                        payload: message,
                        error,
                        timestamp: Date.now().toString()
                    })

                    await consumer.commitOffsets({
                        topic,
                        partition,
                        offset: String(Number(message.offset) + 1)
                    });
                } catch (error) {
                    console.error(`❌ Error processing DLQ message at offset ${message.offset}:`, error);
                    // DLQ mein bhi error aaye to commit mat karo, retry hoga
                    throw error;
                }
            }
        });
    } catch (error) {
        console.error("Error came from performance consumer DLQ", error);
    } finally {
        // Graceful shutdown handling
        process.on('SIGINT', async () => {
            console.log('\n🛑 DLQ Consumer shutting down gracefully...');
            try {
                await consumer.disconnect();
                console.log('✅ DLQ Consumer disconnected successfully');
                process.exit(0);
            } catch (err) {
                console.error('❌ Error during DLQ shutdown:', err);
                process.exit(1);
            }
        });

        process.on('SIGTERM', async () => {
            console.log('\n🛑 DLQ Consumer shutting down gracefully...');
            try {
                await consumer.disconnect();
                console.log('✅ DLQ Consumer disconnected successfully');
                process.exit(0);
            } catch (err) {
                console.error('❌ Error during DLQ shutdown:', err);
                process.exit(1);
            }
        });
    }
}

run().catch(async (error) => {
    console.error("Fatal error in DLQ consumer:", error);
    try {
        await consumer.disconnect();
    } catch (disconnectError) {
        console.error("Error during disconnect:", disconnectError);
    }
    process.exit(1);
});