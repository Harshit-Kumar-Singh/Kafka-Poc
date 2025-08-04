// order-events-producer.js
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'order-events-producer',
  brokers: ['localhost:9092'],
});

const producer = kafka.producer();

const run = async () => {
  await producer.connect();

  for (let i = 1; i <= 15; i++) {
    await producer.send({
      topic: 'order-eventss',
      messages: [
        {
          key: `order-${i}`,
          value: `Order event for order-${i}`,
        },
      ],
    });
    console.log(`🚀 Sent: order-${i}`);
  }

  await producer.disconnect();
};

run();
