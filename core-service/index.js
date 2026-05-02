require('dotenv').config();
const { startConsumer } = require('./consumers/raw_event');
const db = require('./lib/db');

async function main() {
  try {
    await db.init();
    await startConsumer();
  } catch (err) {
    console.error('Failed to start core-service:', err);
    process.exit(1);
  }
}

main();
