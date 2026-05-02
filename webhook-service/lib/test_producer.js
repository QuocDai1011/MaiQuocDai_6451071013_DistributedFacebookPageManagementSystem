require('dotenv').config();
const { publishToKafka } = require('./kafka');

const fakeEvent = {
  event_id: 'test_001',
  event_type: 'comments',
  page_id: 'page_123',
  user_id: 'user_456',
  content: 'Shop ơi giá bao nhiêu vậy?',
  timestamp: new Date().toISOString(),
  raw_payload: {},
};

publishToKafka('raw_events', fakeEvent)
  .then(() => {
    console.log('Test event published');
    process.exit(0);
  })
  .catch(err => {
    console.error(err);
    process.exit(1);
  });
