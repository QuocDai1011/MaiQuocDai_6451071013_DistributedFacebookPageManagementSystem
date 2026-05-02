const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'webhook-service',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
  retry: {
    initialRetryTime: 100,
    retries: 8,
  },
});

const producer = kafka.producer();
let connected = false;

async function ensureConnected() {
  if (!connected) {
    await producer.connect();
    connected = true;
    console.log('Kafka producer connected');
  }
}

async function publishToKafka(topic, message) {
  await ensureConnected();
  await producer.send({
    topic,
    messages: [
      {
        key: message.page_id,
        value: JSON.stringify(message),
      },
    ],
  });
  console.log(`Published to ${topic}:`, message.event_id);
}

process.on('SIGTERM', async () => {
  await producer.disconnect();
});

module.exports = { publishToKafka, kafka };