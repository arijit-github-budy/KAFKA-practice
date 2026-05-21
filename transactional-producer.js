const { Kafka } = require("kafkajs");
const os = require("os");
const crypto = require("crypto");

const INSTANCE_ID = process.env.INSTANCE_ID || `${os.hostname()}-${process.pid}`;

const kafkaConfig = new Kafka({
    clientId: "order-transaction-producer",
    brokers: ["localhost:9093"],
    // Production mein retry config add karo
    retry: {
        retries: 5,
        initialRetryTime: 300,
        maxRetryTime: 30000
    }
});

const producer = kafkaConfig.producer({
    transactionalId: `producer-order-txn-${INSTANCE_ID}`,
    transactionTimeout: 30000, // 60 seconds for production
    maxInFlightRequests: 1,
    idempotent: true, // ⚠️ FIX: boolean true, not number 1
    retry: {
        retries: 5
    }
});

async function processOrder(orderData) {
    console.log(`🔄 Processing order: ${orderData.orderId}...`);
    await new Promise(resolve => setTimeout(resolve, 1000));

    // Random failure simulation
    if (Math.random() < 0.2) {
        throw new Error(`Order processing failed for ${orderData.orderId}`);
    }

    console.log(`✅ Order processed: ${orderData.orderId}`);
    return true;
};

// Send orders to different topic with transaction
async function sendOrderTransaction(transaction, order) {
    const correlationId = crypto.randomUUID(); // same for all topics
    const timestamp = Date.now().toString();

    const eventDetails = {
        eventId: `evt-${order.orderId}`,
        ...order,
        status: "Processed",
        timestamp
    };

    const messageConfig = [
        {
            key: `order-${order.orderId}`,
            value: JSON.stringify(eventDetails),
            timestamp,
            headers: {
                "correlation-id": Buffer.from(String(correlationId)),
                "event-version": Buffer.from("1"),
                "system-id": Buffer.from("order-service"),
                "order-id": Buffer.from(String(order.orderId))
            }
        }
    ];

    await transaction.send({
        topic: "orders-transactional",
        messages: messageConfig
    });

    await transaction.send({
        topic: "orders-payment-transactional",
        messages: messageConfig
    });

    await transaction.send({
        topic: "order-notification-transactional",
        messages: messageConfig
    });

    await transaction.send({
        topic: "order-audit-logs-transactional",
        messages: messageConfig
    });

    console.log(`📤 All messages sent for order: ${order.orderId}`);
}

async function processOrderBatch(orders) {
    // ✅ OPTION 1: Single transaction for entire batch
    // Agar ek order fail ho to saare rollback honge
    const transaction = await producer.transaction();

    try {
        console.log(`\n🔷 Starting BATCH transaction for ${orders.length} orders`);

        for (const order of orders) {
            // Process business logic
            await processOrder(order);

            // Send to all topics
            await sendOrderTransaction(transaction, order);
        }

        // Commit entire batch
        await transaction.commit();
        console.log(`✅ BATCH Transaction COMMITTED - All ${orders.length} orders processed`);
    } catch (error) {
        console.error(`❌ Batch processing failed:`, error.message);

        try {
            await transaction.abort();
            console.log(`🔄 BATCH Transaction ABORTED - All messages rolled back`);
        } catch (abortError) {
            console.error(`❌ CRITICAL: Abort failed, producer state inconsistent: `, abortError);
            // Producer ko reset karo
            throw new Error('Transaction abort failed - producer needs restart');
        }

        throw error; // Re-throw to trigger reconnection
    }
}


async function processOrdersIndividually(orders) {
    // ✅ OPTION 2: Individual transaction per order
    // Har order independent hai

    for (const order of orders) {
        let transaction = null;

        try {
            transaction = await producer.transaction();
            console.log(`\n🔷 Transaction started for order: ${order.orderId}`);

            // Process business logic
            await processOrder(order);

            // Send to all topics one by one
            await sendOrderTransaction(transaction, order);

            // Commit this order
            await transaction.commit();
            console.log(`✅ Transaction COMMITTED for order: ${order.orderId}\n`);

        } catch (error) {
            console.error(`❌ Error for order ${order.orderId}:`, error.message);

            if (transaction) {
                try {
                    await transaction.abort();
                    console.log(`🔄 Transaction ABORTED for order: ${order.orderId}\n`);
                } catch (error) {
                    console.error(`❌ CRITICAL: Abort failed for ${order.orderId}`);
                    throw new Error("Transaction abort failed");
                }
            }

            // Individual failure - continue to next order
            console.log(`⏭️  Continuing to next order...\n`);
        }

        // Small delay between transactions
        await new Promise(resolve => setTimeout(resolve, 500));
    }
}

async function run() {
    let reconnectAttempts = 0;
    const MAX_RECONNECT_ATTEMPTS = 5;

    while (reconnectAttempts < MAX_RECONNECT_ATTEMPTS) {
        try {
            await producer.connect();
            console.log("✅ Producer connected successfully");

            const orders = [
                { orderId: "ORD-001", customerId: "CUST-101", amount: 1000, items: ["item1", "item2"] },
                { orderId: "ORD-002", customerId: "CUST-102", amount: 2000, items: ["item3"] },
                { orderId: "ORD-003", customerId: "CUST-103", amount: 1500, items: ["item4", "item5"] }
            ];

            // Strategy 1: Batch transaction (all-or-nothing)
            await processOrderBatch(orders);

            // Strategy 2: Individual transactions (independent orders)
            // await processOrdersIndividually(orders);

            // Success - reset reconnect counter
            reconnectAttempts = 0;
            break;
        } catch (error) {
            console.error("❌ Producer error:", error.message);
            reconnectAttempts++;

            if (reconnectAttempts < MAX_RECONNECT_ATTEMPTS) {
                console.log(`🔄 Reconnecting... (Attempt ${reconnectAttempts}/${MAX_RECONNECT_ATTEMPTS})`);

                try {
                    await producer.disconnect();

                } catch (disconnectError) {
                    console.error("Disconnect error:", disconnectError.message);
                }

                // Exponential backoff
                await new Promise(resolve => setTimeout(resolve, Math.min(1000 * Math.pow(2, reconnectAttempts), 10000)));
            } else {
                console.error("❌ Max reconnect attempts reached");
                throw error;
            }

        }
    }
}

// Gracefull shutting handler
let shuttingDown = false;

async function gracefullShutdown(signal) {
    if (shuttingDown) return;

    shuttingDown = true;

    console.log(`\n🛑 ${signal} received - shutting down gracefully...`);

    try {
        await producer.disconnect();
        console.log('✅ Producer disconnected successfully')
        process.exit(0)
    } catch (error) {
        console.error('❌ Error during shutdown:', error);
        process.exit(1);
    }
}

process.on("SIGINT", () => gracefullShutdown("SIGINT"));
process.on("SIGTERM", () => gracefullShutdown("SIGTERM"));

// Run the producer
run().catch(async (error) => {
    console.error("Fatal error:", error);
    
    try{
        await producer.disconnect();
        console.log('✅ Producer disconnected successfully');
        process.exit(0);
    } catch (disconnectError) {
        console.error("Error during disconnect:", disconnectError);
        process.exit(1);
    }
});