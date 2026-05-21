const kafka = require('./client');

// Partition decide formula
// partition = hash (account_id) % number_of_partitions

async function init() {
    let admin = null;
    try {
        admin = kafka.admin();
        console.log("Admin connecting...");
        await admin.connect();
        console.log("Admin connected");

        const listTopics = await admin.listTopics();
        console.log("List of topics: ", listTopics);

        console.log("Creating topics...");
        await admin.createTopics({
            topics: [
                {
                    topic: "test-topic-one",
                    numPartitions: 2,
                    replicationFactor: 1
                },
                {
                    topic: "test-topic-two",
                    numPartitions: 2,
                    replicationFactor: 1
                }
            ]
        })
        console.log("Topics created");

        const afterListTopics = await admin.listTopics();
        console.log("after: List of topics: ", afterListTopics);

        console.log("Disconnecting admin...");
        await admin.disconnect();
        console.log("Disconnected admin");
    } catch (error) {
        console.error("Error came from kafka init: ", error);
        await admin.disconnect();
    }
}

init();