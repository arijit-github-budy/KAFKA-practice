const { Kafka } = require("kafkajs");
const crypto = require("crypto");
const os = require("os");

// Generate unique instance ID (can use hostname, process ID, or config)
// Production mein yeh environment variable ya config se aana chahiye
const INSTANCE_ID = process.env.INSTANCE_ID || `${os.hostname()}-${process.pid}`;

const kafkaConfig = new Kafka({
    clientId: "order-transaction-producer",
    brokers: ["localhost:9093"],
    retry: {
        retries: 3,
        initialRetryTime: 300,
        maxRetryTime: 30000,
    }
});

// 🔑 EOS Configuration (KafkaJS Documentation)
const producer = kafkaConfig.producer({
    transactionalId: `producer-order-service-tx-${INSTANCE_ID}`, // Unique per instance, same after restart
    maxInFlightRequests: 1, // ⚠️ REQUIRED for EOS - ensures ordering and prevents duplicates
    idempotent: true, // ⚠️ REQUIRED for EOS - prevents duplicate messages
    transactionTimeout: 30000, // 30 seconds
    // transactionTimeout: 60000, // 60 seconds for production
    retry: {
        retries: 3,
    }
});

// Simulate order function
async function processOrder(orderData) {
    console.log(`🔄 Processing order: ${orderData.orderId}...`);

    //simulate some business logic
    await new Promise(resolve => setTimeout(resolve, 1000));

    // Random failure for testing
    if (Math.random() < 0.3) {
        throw new Error(`Order processing failed for ${orderData.orderId}`);
    }

    console.log(`✅ Order processed successfully: ${orderData.orderId}`);
    return true;
}

async function run() {
    try {
        await producer.connect();
        console.log("✅ Producer connected successfully");

        // Example: Multiple orders process karo transactionally
        const orders = [
            { orderId: "ORD-001", customerId: "CUST-101", amount: 1000, items: ["item1", "item2"] },
            { orderId: "ORD-002", customerId: "CUST-102", amount: 2000, items: ["item3"] },
            { orderId: "ORD-003", customerId: "CUST-103", amount: 1500, items: ["item4", "item5"] }
        ];

        for (const order of orders) {
            // Initiate transaction object
            const transaction = await producer.transaction();
            console.log(`\n📦 Transaction started for order: ${order.orderId}`);

            try {
                // Business logic
                await processOrder(order);

                const eventDetails = {
                    eventId: `evt-${order.orderId}`,
                    ...order,
                    status: "processed"
                };

                // Message send to order topic
                // ⚠️ IMPORTANT: value must be string/Buffer, not object (KafkaJS requirement)
                await transaction.send({
                    topic: "orders-transactional",
                    messages: [
                        {
                            key: `order-product-${order.orderId}`,
                            value: JSON.stringify(eventDetails), // ⚠️ FIX: Must be stringified
                            timestamp: Date.now().toString(),
                            headers: {
                                "correlation-id": Buffer.from(String(crypto.randomUUID())),
                                "event-version": Buffer.from(String("1")),
                                "system-id": Buffer.from("order-service-performance"),
                                "order-id": Buffer.from(String(eventDetails.orderId))
                            }
                        }
                    ]
                });

                console.log(`📤 Sent order to 'orders-transactional' topic: ${order.orderId}`);

                // Message send to order notification topic
                await transaction.send({
                    topic: "order-notification-transactional",
                    messages: [
                        {
                            key: `order-product-${order.orderId}`,
                            value: JSON.stringify(eventDetails), // ⚠️ FIX: Must be stringified
                            timestamp: Date.now().toString(),
                            headers: {
                                "correlation-id": Buffer.from(String(crypto.randomUUID())),
                                "event-version": Buffer.from(String("1")),
                                "system-id": Buffer.from("order-service-performance"),
                                "order-id": Buffer.from(String(eventDetails.orderId))
                            }
                        }
                    ]
                });

                console.log(`📤 Sent notification to 'order-notification-transactional' topic: ${order.orderId}`);

                // Message send to order audit logs topic
                await transaction.send({
                    topic: "order-audit-logs-transactional",
                    messages: [
                        {
                            key: `order-product-${order.orderId}`,
                            value: JSON.stringify(eventDetails), // ⚠️ FIX: Must be stringified
                            timestamp: Date.now().toString(),
                            headers: {
                                "correlation-id": Buffer.from(String(crypto.randomUUID())),
                                "event-version": Buffer.from(String("1")),
                                "system-id": Buffer.from("order-service-performance"),
                                "order-id": Buffer.from(String(eventDetails.orderId))
                            }
                        }
                    ]
                });

                console.log(`📤 Sent audit log to 'order-audit-logs-transactional' topic: ${order.orderId}`);


                // Commit transaction
                await transaction.commit();

                console.log(`✅ Transaction COMMITTED for order: ${order.orderId}`);
                console.log(`   → All messages are now visible to consumers\n`);
            } catch (error) {
                console.error(`❌ Error processing order ${order.orderId}:`, error.message);

                try {
                    await transaction.abort();
                    console.log(`🔄 Transaction ABORTED for order: ${order.orderId}`);
                    console.log(`   → No messages were sent (all rolled back)\n`);
                } catch (abortError) {
                    console.error(`❌ Error aborting transaction:`, abortError);
                    // Agar abort fail ho, to producer ko reset karna padega
                    // Yeh rare case hai, but handle karna chahiye
                }
            }
        }


        // Small delay between transactions (optional)
        await new Promise(resolve => setTimeout(resolve, 1000));
    } catch (error) {
        console.error("Error came from transaction producer side: ", error);
    } finally {
        // Graceful shutdown
        await producer.disconnect();
        console.log("👋 Producer disconnected");
    }
}


// Handle graceful shutdown
process.on('SIGINT', async () => {
    console.log('\n🛑 Shutting down producer gracefully...');
    try {
        await producer.disconnect();
        console.log('✅ Producer disconnected successfully');
        process.exit(0);
    } catch (error) {
        console.error('❌ Error during shutdown:', error);
        process.exit(1);
    }
});

process.on('SIGTERM', async () => {
    console.log('\n🛑 Shutting down producer gracefully...');
    try {
        await producer.disconnect();
        console.log('✅ Producer disconnected successfully');
        process.exit(0);
    } catch (error) {
        console.error('❌ Error during shutdown:', error);
        process.exit(1);
    }
});

// Run the producer
run().catch(async () => {
    try {
        await producer.disconnect();
    } catch (disconnectError) {
        console.error("Error during disconnect:", disconnectError);
    }

    process.exit(1);
});
