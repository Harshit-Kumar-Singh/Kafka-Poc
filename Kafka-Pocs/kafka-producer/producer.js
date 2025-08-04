const { Kafka } = require('kafkajs');
const kafka = new Kafka({ clientId: 'multi-producer', brokers: ['localhost:9092'] });
const producer = kafka.producer();

const run = async () => {
  await producer.connect();

  for (let i = 1; i <= 10; i++) {
    await producer.send({
      topic: 'orders',
      messages: [{ key: `order-${i}`, value: `Order #${i}` }],
    });
    console.log(`🚀 Sent: Order #${i}`);
  }

  await producer.disconnect();
};

run();
