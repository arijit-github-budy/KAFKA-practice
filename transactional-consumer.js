const { Kafka } = require("kafkajs");
const os = require("os");

const INSTANCE_ID = process.env.INSTANCE_ID || `${os.hostname()}-${process.pid}`;

const kafkaConfig = new Kafka({
    clientId: `consumer-order-service-tx-${INSTANCE_ID}`,
    brokers: ["localhost:9093"]
});

const consumer = kafkaConfig.consumer({
    groupId: "transactional-order-consumer-group",
    readUncommitted: false,
    sessionTimeout: 30000,
    heartbeatInterval: 3000,
    maxWaitTimeInMs: 5000,
    retry: {
        retries: 5
    }
});



// Simulate Message handlers
async function handleOrder(orderData) {
    console.log(`\n📦 Processing Order:`);
    console.log(`   Order ID: ${orderData.orderId}`);
    console.log(`   Customer: ${orderData.customerId}`);
    console.log(`   Amount: ₹${orderData.amount}`);
    console.log(`   Items: ${orderData.items.join(", ")}`);
    console.log(`   Status: ${orderData.status}`);

    // Simulate processing delay
    await new Promise(resolve => setTimeout(resolve, 100));

    // ❌ simulate random failure
    if (Math.random() < 0.3) {
        throw new Error("Random processing failure");
    }


    return true;
}

async function handlePayment(orderData) {
    console.log(`\n📦 Order Payment:`);
    console.log(`   Order ID: ${orderData.orderId}`);
    console.log(`   Customer: ${orderData.customerId}`);
    console.log(`   Amount: ₹${orderData.amount}`);
    console.log(`   Items: ${orderData.items.join(", ")}`);
    console.log(`   Status: ${orderData.status}`);

    // Simulate processing delay
    await new Promise(resolve => setTimeout(resolve, 100));

    // ❌ simulate random failure
    if (Math.random() < 0.3) {
        throw new Error("Random processing failure");
    }


    return true;
}

async function handleNotification(notificationData) {
    console.log(`\n📧 Sending Notification:`);
    console.log(`   Customer: ${notificationData.customerId}`);
    console.log(`   Order ID: ${notificationData.orderId}`);
    console.log(`   Amount: ₹${notificationData.amount}`);

    // Send email/SMS/push notification
    await new Promise(resolve => setTimeout(resolve, 100));

    // ❌ simulate random failure
    if (Math.random() < 0.3) {
        throw new Error("Random processing failure");
    }

    return true;
}

async function handleAuditLog(auditData) {
    console.log(`\n📝 Logging Audit:`);
    console.log(`   Order ID: ${auditData.orderId}`);
    console.log(`   Status: ${auditData.status}`);
    console.log(`   Event ID: ${auditData.eventId}`);

    // Write to audit log database/file
    await new Promise(resolve => setTimeout(resolve, 50));

    // ❌ simulate random failure
    if (Math.random() < 0.3) {
        throw new Error("Random processing failure");
    }

    return true;
}


// ✅ Idempotency check using correlation-id
const processedMessages = new Set() // Production mein Redis/Database use karo

function isMessageProcessed(correlationId) {
    return (processedMessages.has(correlationId));
}

function markMessageProcessed(correlationId) {
    processedMessages.add(correlationId);

    // Cleanup old entries (keep last 10000)
    if (processedMessages.size > 10000) {
        const iterator = processedMessages.values();
        for (let i = 0; i < 1000; i++) {
            processedMessages.delete(iterator.next().value);
        }
    }
}

async function processedMessage(topic, partition, message) {
    const key = message.key?.toString();
    const value = JSON.parse(message.value?.toString());
    const correlationId = message.headers?.["correlation-id"]?.toString();

    console.log(`\n${'='.repeat(50)}`);
    console.log(`📨 Message Received:`);
    console.log(`   Topic: ${topic}`);
    console.log(`   Partition: ${partition}`);
    console.log(`   Offset: ${message.offset}`);
    console.log(`   Key: ${key}`);
    console.log(`   Correlation ID: ${correlationId}`);
    console.log(`${'='.repeat(50)}`);

    // ✅ Idempotency check
    if (correlationId && isMessageProcessed(correlationId)) {
        console.log(`⚠️  Message already processed (duplicate) - skipping`);
        return true; // Return success to commit offset
    }

    let processed = false;

    switch (topic) {
        case "orders-transactional":
            processed = await handleOrder(value);
            break;

        case "orders-payment-transactional":
            processed = await handlePayment(value);
            break;

        case "order-notification-transactional":
            processed = await handleNotification(value);
            break;

        case "order-audit-logs-transactional":
            processed = await handleAuditLog(value);
            break;

        default:
            console.log(`⚠️  Unknown topic: ${topic}`);
            return false;
    }

    if (correlationId && processed) {
        markMessageProcessed(correlationId);
    }

    return processed;
}

async function run() {
    try {
        await consumer.connect();
        console.log("✅ Consumer connected successfully");

        await consumer.subscribe({
            topics: ["orders-transactional", "orders-payment-transactional", "order-notification-transactional", "order-audit-logs-transactional"],
            fromBeginning: false
        });

        console.log("\n🚀 Consumer started and listening...");
        console.log("📌 Isolation Level: READ_COMMITTED");
        console.log("   → Only committed transactions visible");
        console.log("   → Aborted transactions invisible");
        console.log("⏳ Waiting for messages...\n");

        // Rebalancing listeners
        consumer.on("consumer.group_join", ({ payload }) => {
            console.log('\n🔄 Consumer group rebalanced');
            console.log(`   Member ID: ${payload.memberId}`);
            console.log(`   Leader ID: ${payload.leaderId}`);
        });

        consumer.on("consumer.disconnect", () => {
            console.log('\n⚠️  Consumer disconnected');
        });

        // start consuming
        await consumer.run({
            autoCommit: false,
            partitionsConsumedConcurrently: 1,
            eachMessage: async ({ topic, partition, message, heartbeat, pause }) => {
                try {
                    // Process the message
                    const processedStatus = await processedMessage(topic, partition, message);

                    if (!processedStatus) {
                        console.log(`❌ Message processing failed - will retry`);
                        // Don't commit offset - message will be reprocessed
                        return;
                    }

                    // ✅ Commit offset ONLY after successful processing
                    // ⚠️ IMPORTANT: commitOffsets expects ARRAY, not object
                    await consumer.commitOffsets([{
                        topic,
                        partition,
                        offset: (Number(message.offset) + 1).toString()
                    }]);

                    console.log(`✅ Message processed and offset committed\n`);

                    // Send heartbeat to prevent rebalancing
                    await heartbeat();
                } catch (error) {
                    console.error(`\n❌ Error processing message:`, error.message);
                    console.error(`   Topic: ${topic}, Partition: ${partition}, Offset: ${message.offset}`);

                    // ⚠️ CRITICAL: Decide retry strategy

                    // Option 1: Pause partition and retry later
                    const pausePartition = 5000; // 5 second
                    console.log(`⏸️  Pausing partition for ${pausePartition}ms`);
                    pause();
                    setTimeout(() => consumer.resume([
                        {
                            topic,
                            partitions: [partition]
                        }
                    ]), pausePartition);


                    // Option 2: Send to dead letter queue
                    // await sendTODLQ(topic, partition, message, error);
                    // await commitOffsets({
                    //     topic,
                    //     partition,
                    //     offset: (Number(message.offset) + 1).toString()
                    // })

                    // Option 3: Stop consumer completely
                    // throw error;

                    // Don't commit offset - message will be reprocessed after resume
                }
            }
        });
    } catch (error) {
        console.error("\n❌ Consumer error:", error);
        throw error;
    }
}

// Gracefull shutdown
let isShuttingdown = false;

async function gracefullShutdown(signal) {
    if (isShuttingdown) return;

    isShuttingdown = true;

    console.log(`\n🛑 ${signal} received - shutting down gracefully...`);

    try {
        // Consumer disconnect automatically commits pending offsets
        await consumer.disconnect();
        console.log('✅ Consumer disconnected successfully');
        process.exit(0);
    } catch (error) {
        console.error('❌ Error during shutdown:', error);
        process.exit(1);
    }
}

process.on("SIGINT", () => gracefullShutdown("SIGINT"));
process.on("SIGTERM", () => gracefullShutdown("SIGTERM"));

// Unhandled rejection handler
process.on("unhandledRejection", (reason, promise) => {
    console.error('❌ Unhandled Rejection at:', promise, 'reason:', reason);
    gracefullShutdown('UNHANDLED_REJECTION');
});

// Uncaught exception handler
process.on("uncaughtException", (error, origin) => {
    console.error('❌ uncaught exeption at:', 'error: ', error, 'origin:', origin);
    gracefullShutdown('UNHANDLED_REJECTION');
});

run().catch(async (error) => {
    console.error("Fatal error:", error);

    try {
        await consumer.disconnect();
    } catch (disconnectError) {
        console.error("Error during disconnect:", disconnectError);
    }

    process.exit(1);
});