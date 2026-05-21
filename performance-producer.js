/* 
PRODUCER — ALL PERFORMANCE KNOBS APPLIED

✅ Concepts used:

1. lingerMs : Lets wait for some couple of millisecond and then create batch with all messages. It will prevent Har message almost alag request ban jaata hai, Network overhead zyada, Throughput kam

2. batchSize : Maximum batch size. Small JSON events (64KB), Heavy Payload (128KB), Low latency (small)

3. compression : It will help to low the network cost. It is solve some problems like kafka seems slow, newtwork is getting expensive, payload JSON is heavy. Here producer compress the message and broker + consumer automatically decompress the messages.
Normal (Prod) : SNAPPY, Max compression : GZIP, Low CPU (NONE)

4. headers : It is a kfka meta data (binary format) that producer attach with every messages

5. timestamp : It is also add in messages to track events

6. key (ordering) : It will help to producer messages in its correct partition. this will help to maintain order in partition

7. safe producer config : 
*/

const { Kafka, CompressionTypes } = require("kafkajs");
const crypto = require("crypto");

const kafkaConfig = new Kafka({
    clientId: "order-producer-performance",
    brokers: ["localhost:9093"]
});

const producer = kafkaConfig.producer({
    // 🔒 Safety + performance
    idempotent: true, // Prevent duplication to send same message to brocker again due to network glitch, producer retry
    maxInFlightRequests: 5, // It controlls parallelism. How many request can send to producer at a time. It helps to utilize the network load. Always use with idempotent to prevent ordering risk

    // It prevents transient failiure tolerance. Kafka will retry and resend messages due to broker busy, network spike, leader election even without knowing you.
    retry: {
        retries: 5
    },

    // 🚀 Performance tuning
    // Note: Kafkajs library currently is not supporting but it is very usefull to tune performance
    // Kafkajs internally handle this batching, other library might not handle internally
    // lingerMs: 10,  // Lets wait for some couple of millisecond and then create batch with all messages.
    // batchSize: 1024 * 64  // Maximum batch size.
});

async function run() {
    try {
        await producer.connect();

        const messages = [];

        for (let i = 1; i <= 100; i++) {
            const eventDetails = {
                eventId: `evt-${i}`,
                orderId: i,
                amount: 500 + i
            };

            // First ready all the messages before sending
            messages.push(
                {
                    key: `order-product-${eventDetails.orderId}`,
                    value: JSON.stringify(eventDetails),
                    timestamp: Date.now().toString(),
                    headers: {
                        "correlation-id": Buffer.from(String(crypto.randomUUID())),
                        "event-version": Buffer.from(String("1")),
                        "retry-count": Buffer.from(String("0")),
                        "system-id": Buffer.from("order-service-performance"),
                        "order-id": Buffer.from(String(eventDetails.orderId))
                    }
                }
            );

            console.log(
                `📤 PRODUCER | orderId=${eventDetails.orderId} | key=${String(eventDetails.orderId)}`
            );
        }

        // Sending all mesages
        await producer.send({
            topic: "orders-performance",
            compression: CompressionTypes.GZIP,
            messages
        })

        console.log("✅ All messages sent successfully");
    } catch (error) {
        console.error("Error came from producer section: ", error);
    } finally {
        await producer.disconnect();
        console.log("🔌 Producer disconnected");
    }
}

run();