const { Kafka, Partitioners } = require("kafkajs");

const kafkaConfig = new Kafka({
    clientId: "order-producer",
    brokers: ["localhost:9093"]
});

const topic_name = "order-events";

const orderProducer = kafkaConfig.producer({ 
    createPartitioner: Partitioners.LegacyPartitioner
});

async function init(){
    try {
        await orderProducer.connect();

        for (let i=1; i<=10; i++){
            await orderProducer.send({
                topic: topic_name,
                messages: [
                    {
                        // key: "order-123", // If you provide key it will go into same partition and maintain the order
                        value: `Order step ${i}`
                    }
                ]
            });

            console.log(`Sent: Order step ${i}`);
        }

        await orderProducer.disconnect();
    } catch (error) {
        console.error("Error came from order producer: ", error);
        await orderProducer.disconnect();
    }
};

init();