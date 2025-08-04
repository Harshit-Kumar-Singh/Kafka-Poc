const { Kafka } = require('kafkajs');


const kafka = new Kafka({ clientId: 'indexing-client', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'indexing-group' });

const run = async () => {
  await consumer.connect();
  await consumer.subscribe({ topic: 'orders', fromBeginning: true });

  await consumer.run({
    autoCommit : false,
    eachMessage: async ({ topic, partition, message }) => {
      const key = message.key.toString();
      console.log(`🟦 Indexing: ${key} , Partition : ${partition}`);
      await new Promise((r) => setTimeout(r, 500)); // simulate processing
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
