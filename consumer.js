const kafka = require('./client');

async function init() {
    let consumer = null;
    try {
        consumer = kafka.consumer({ groupId: 'test-consumer-group' });

        console.log("Consumer connecting...");

        await consumer.connect(); // await add kiya - yeh async operation hai

        console.log("Consumer connected");

        await consumer.subscribe({
            topics: ['test-topic-one', 'test-topic-two'],
            fromBeginning: true
        });

        await consumer.run({
            eachMessage: async ({ topic, partition, message, heartbeat, pause }) => {
                try {
                    // Convert Buffer to string first
                    const messageValueStr = message.value ? message.value.toString() : null;
                    const messageKey = message.key ? message.key.toString() : null;
                    
                    let messageValue = JSON.parse(messageValueStr);
                    
                    console.log(`Message received on topic ${topic} in partition ${partition} at offset ${message.offset}:`);
                    console.log(`  Key: ${messageKey}`);
                    console.log(`  Value:`, messageValue);
                } catch (error) {
                    console.error(`Error processing message from topic ${topic}, partition ${partition}:`, error);
                }
            }
        })
    } catch (error) {
        console.error("Error came from kafka init: ", error);
        if (consumer) {
            await consumer.disconnect();
        }
    }
}

init();