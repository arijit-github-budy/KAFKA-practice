const { Kafka } = require("kafkajs");

const kafkaConfig = new Kafka({
    clientId: `order-consumer-${process.pid}`,
    brokers: ['localhost:9093']
});

const consumer_group_id = "order-processing-group";

const topic_name = "order-events";

const orderConsumer = kafkaConfig.consumer({ 
    groupId: consumer_group_id
});

const processOrder = async (order) => {
  console.log("➡️ Starting order processing:", order);

  // simulate async work (DB / API call)
  await new Promise((resolve) => setTimeout(resolve, 1000));

  // simulate random failure
  if (Math.random() < 0.3) {
    throw new Error("❌ DB error while saving order");
  }

  console.log("✅ Order processed successfully:", order);
};


async function run(){
    try {
        await orderConsumer.connect();

        await orderConsumer.subscribe({
            topic: topic_name,
            fromBeginning: true
        })

        console.log(`Consumer (${process.pid}}) start consuming...`);

        orderConsumer.run({
            autoCommit: true, // By default it is true, but if you want manual commit it will become false
            eachMessage: async ({ topic, partition, message, heartbeat, pause }) => {
                console.log(`PID ${process.pid} | Topic: ${topic} | Partition: ${partition} | Key: ${message.key && message.key.toString()} | Value: ${message.value.toString()}`)

                await processOrder(message.value.toString());

                // ❗ Offset + 1 kyun?

                // Kafka ka rule:
                // Commit offset = next message to read
                // Agar current offset = 5
                // Commit karna hai 6
                // 📌 Matlab:
                // “Kafka bhai, offset 5 safely process ho chuka hai”

                await orderConsumer.commitOffsets([
                    {
                        topic,
                        partition,
                        offset: (Number(message.offset) + 1).toString()
                    }
                ])
            }
        });
    } catch (error) {
        console.error("Error came from order consumer: ", error);
    }
};

run();