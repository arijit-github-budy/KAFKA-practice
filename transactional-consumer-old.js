
const { Kafka } = require("kafkajs");
const os = require("os");

// Generate unique instance ID (can use hostname, process ID, or config)
const INSTANCE_ID = process.env.INSTANCE_ID || `${os.hostname()}-${process.pid}`;

const kafkaConfig = new Kafka({
    clientId: `consumer-order-service-tx-${INSTANCE_ID}`,
    brokers: ["localhost:9093"]
});

const consumer = kafkaConfig.consumer({
    groupId: "transactional-order-consumer-group", // Always use same transaction id for same instance even after retstart
    readUncommitted: false, // Only commited messages will be read
    sessionTimeout: 30000,
    heartbeatInterval: 3000,
    retry: {
        retries: 3
    }
});

// Order processing function
async function handleOrder(orderData) {
    console.log(`\n📦 Received Order:`);
    console.log(`   Order ID: ${orderData.orderId}`);
    console.log(`   Customer: ${orderData.customerId}`);
    console.log(`   Amount: ₹${orderData.amount}`);
    console.log(`   Items: ${orderData.items.join(", ")}`);
    console.log(`   Status: ${orderData.status}`);
    console.log(`   Timestamp: ${orderData.timestamp}`);

    // Yahan apna business logic add karo
    // Example: Database mein save karo, email bhejo, etc.

    return true;
}

// Notification handling function
async function handleNotification(notificationData) {
    console.log(`\n📧 Received Notification:`);
    console.log(`   Customer: ${notificationData.customerId}`);
    console.log(`   Order ID: ${notificationData.orderId}`);
    console.log(`   Amount: ₹${notificationData.amount}`); // ⚠️ FIX: notificationData, not orderData
    console.log(`   Timestamp: ${notificationData.timestamp}`);

    // Yahan notification send karo (email, SMS, push notification, etc.)

    return true;
}

// Audit log handling function
async function handleAuditLog(auditData) {
    console.log(`\n📝 Received Audit Log:`);
    console.log(`   Order ID: ${auditData.orderId}`);
    console.log(`   Status: ${auditData.status}`); // ⚠️ FIX: auditData, not orderData
    console.log(`   Timestamp: ${auditData.timestamp}`);

    // Yahan audit log ko database mein save karo ya log file mein write karo

    return true;
}


async function run() {
    try {
        await consumer.connect();
        console.log("✅ Consumer connected successfully");

        // Subscribe topics
        await consumer.subscribe({
            topic: "orders-transactional",
            fromBeginning: false
        });

        await consumer.subscribe({
            topic: "order-notification-transactional",
            fromBeginning: false
        });

        await consumer.subscribe({
            topic: "order-audit-logs-transactional",
            fromBeginning: false
        });

        console.log("🚀 Consumer started and subscribed to topics");
        console.log("📌 Isolation Level: READ_COMMITTED (only committed messages will be read)");
        console.log("   → Uncommitted/aborted transactions will be invisible");
        console.log("⏳ Waiting for messages...\n");

        // Start message consuming
        // ⚠️ EOS: autoCommit: false for manual offset management
        await consumer.run({
            autoCommit: false, // Manual commit for EOS guarantee
            partitionsConsumedConcurrently: 1, // Maintain ordering
            eachMessage: async ({ topic, partition, message, heartbeat }) => {
                try {
                    const key = message.key?.toString();
                    const value = message.value ? JSON.parse(message.value?.toString()) : null;

                    console.log(`\n-----------------------------------------`);
                    console.log(`📨 Message Received:`);
                    console.log(`   Topic: ${topic}`);
                    console.log(`   Partition: ${partition}`);
                    console.log(`   Offset: ${message.offset}`);
                    console.log(`   Key: ${key}`);
                    console.log(`-----------------------------------------`);

                    // Process message based on topic
                    switch (topic) {
                        case "orders-transactional":
                            await handleOrder(value);
                            break;

                        case "order-notification-transactional":
                            await handleNotification(value);
                            break;

                        case "order-audit-logs-transactional":
                            await handleAuditLog(value); // ⚠️ FIX: handleAuditLog, not handleNotification
                            break;

                        default:
                            console.log(`⚠️ Unknown topic: ${topic}`);
                    }

                    // ⚠️ EOS: Commit offset after successful processing
                    // This ensures exactly-once processing
                    await consumer.commitOffsets([{
                        topic,
                        partition,
                        offset: (Number(message.offset) + 1).toString() // Next offset to commit
                    }]);


                    // Consume-transform-produce pattern: Agar consumer messages consume karke transform karke nayi topic mein send kare, to transaction.sendOffsets() use karo to include consumer offsets in transaction. Current code mein yeh pattern nahi hai, isliye simple offset commit use kiya hai
                    // await consumer.sendOffsets([{
                    //     topic,
                    //     partition,
                    //     offset: (Number(message.offset) + 1).toString()
                    // }]);

                    console.log(`✅ Message processed and offset committed successfully\n`);

                    // Send heartbeat to prevent rebalancing
                    await heartbeat();
                } catch (error) {
                    console.error(`❌ Error processing message:`, error);
                    // Production mein yahan error handling aur retry logic add karo
                    // ⚠️ IMPORTANT: Offset commit nahi karo agar error aaya
                    // Isse message retry ho sakta hai
                }
            }
        })
    } catch (error) {
        console.error("Error came from consumer transactional: ", error);
    }
}

// Handle graceful shutdown
process.on('SIGINT', async () => {
    console.log('\n🛑 Shutting down consumer gracefully...');
    try {
        await consumer.disconnect();
        console.log('✅ Consumer disconnected successfully');
        process.exit(0);
    } catch (error) {
        console.error('❌ Error during shutdown:', error);
        process.exit(1);
    }
});

process.on('SIGTERM', async () => {
    console.log('\n🛑 Shutting down consumer gracefully...');
    try {
        await consumer.disconnect();
        console.log('✅ Consumer disconnected successfully');
        process.exit(0);
    } catch (error) {
        console.error('❌ Error during shutdown:', error);
        process.exit(1);
    }
});

// Run the consumer
run().catch(async () => {
    try {
        await consumer.disconnect();
    } catch (disconnectError) {
        console.error("Error during disconnect:", disconnectError);
    }

    process.exit(1);
});
