const { kafka } = require('./kafka');

async function createTopics() {
  const admin = kafka.admin();
  await admin.connect();
  await admin.createTopics({
    waitForLeaders: true,
    topics: [
      { topic: 'raw_events', numPartitions: 3, replicationFactor: 1 },
      { topic: 'send_failed', numPartitions: 1, replicationFactor: 1 },
      { topic: 'dead_letter', numPartitions: 1, replicationFactor: 1 },
    ],
  });
  console.log('Kafka topics created');
  await admin.disconnect();
}

module.exports = { createTopics };
