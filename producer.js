const kafka = require('./client');
const { Partitioners } = require('kafkajs');

async function init() {
    let producer = null;
    try {
        // LegacyPartitioner use karein taaki purana behavior retain rahe
        producer = kafka.producer({ 
            createPartitioner: Partitioners.LegacyPartitioner 
        });

        console.log("Producer connecting...");
        await producer.connect(); // Use await to make sure producer is connected before proceeding
        console.log("Producer connected");

        await producer.send({ // Use await here to wait for the message send to complete
            topic: "test-topic-one",
            messages: [
                {
                    key: "test-key-one",
                    value: JSON.stringify({ message: "test-value-ek bar" })
                },
                {
                    key: "test-key-two",
                    value: JSON.stringify({ message: "test-value-do bar" })
                }
            ],
        });

        console.log("Message sent");

        // Disconnect the producer after sending the message
        console.log("Disconnecting producer...");
        await producer.disconnect(); // Uncommented and used await
        console.log("Disconnected producer");
    } catch (error) {
        console.error("Error came from kafka init: ", error);
        if (producer) {
            await producer.disconnect(); // Ensure disconnect happens if error occurs
        }
    }
}

init();
