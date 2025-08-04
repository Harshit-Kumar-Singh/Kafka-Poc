const { Kafka } = require('kafkajs');
const { argv } = require('process');

const groupId = argv[2];     // e.g., "group-a"
const consumerId = argv[3];  // e.g., "consumer-1"

if (!groupId || !consumerId) {
  console.log('Usage: node order-events-consumer.js <groupId> <consumerId>');
  process.exit(1);
}

const kafka = new Kafka({
  clientId: consumerId,
  brokers: ['localhost:9092'],
});

const consumer = kafka.consumer({ groupId });

const run = async () => {
  await consumer.connect();
  await consumer.subscribe({ topic: 'order-eventss', fromBeginning: true });

  consumer.on(consumer.events.GROUP_JOIN, () => {
    console.log(`🔄 ${consumerId} joined group ${groupId}`);
  });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      console.log(
        `📦 ${consumerId} [${groupId}] → Partition ${partition} → ${message.key.toString()} : ${message.value.toString()}`
      );
    },
  });
};

run();
