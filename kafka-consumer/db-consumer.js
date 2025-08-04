const { Kafka } = require('kafkajs');


const kafka = new Kafka({ clientId: 'db-client', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'db-group' });

const run = async () => {
  await consumer.connect();
  await consumer.subscribe({ topic: 'orders', fromBeginning: true });

  await consumer.run({
    autoCommit : false,
    eachMessage: async ({ topic, partition, message }) => {
      const key = message.key.toString();
      console.log(`🟥 Inserting to DB: ${key}, Partition : ${partition}`);
      await new Promise((r) => setTimeout(r, 800)); // simulate slower DB insert
          // ✅ Manually commit
        await consumer.commitOffsets([
        {
            topic,
            partition,
            offset: (parseInt(message.offset) + 1).toString(), // next offset
        },
        ]);
    },
  });
};

run();
