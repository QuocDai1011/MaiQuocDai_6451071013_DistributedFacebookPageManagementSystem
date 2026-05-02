const { Pool } = require('pg');

const pool = new Pool({
  host: process.env.DB_HOST || 'localhost',
  port: process.env.DB_PORT || 5432,
  database: process.env.DB_NAME || 'events_db',
  user: process.env.DB_USER || 'admin',
  password: process.env.DB_PASSWORD || 'secret',
});

// Tạo bảng nếu chưa có
async function init() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS events (
      event_id TEXT PRIMARY KEY,
      status TEXT NOT NULL DEFAULT 'received',
      metadata JSONB,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      updated_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS blacklist (
      user_id TEXT PRIMARY KEY,
      page_id TEXT,
      reason TEXT,
      spam_count INT DEFAULT 1,
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);
  console.log('DB initialized');
}

async function updateStatus(eventId, status, metadata = null) {
  await pool.query(
    `INSERT INTO events (event_id, status, metadata, updated_at)
     VALUES ($1, $2, $3, NOW())
     ON CONFLICT (event_id)
     DO UPDATE SET status = $2, metadata = $3, updated_at = NOW()`,
    [eventId, status, metadata ? JSON.stringify(metadata) : null]
  );
}

async function getSpamCount(userId, pageId, windowHours = 24) {
  const res = await pool.query(
    `SELECT COUNT(*) as count FROM events
     WHERE metadata->>'userId' = $1
       AND metadata->>'pageId' = $2
       AND metadata->>'isSpam' = 'true'
       AND created_at > NOW() - INTERVAL '${windowHours} hours'`,
    [userId, pageId]
  );
  return parseInt(res.rows[0].count, 10);
}

async function addToBlacklist(userId, pageId, reason) {
  await pool.query(
    `INSERT INTO blacklist (user_id, page_id, reason, spam_count)
     VALUES ($1, $2, $3, 1)
     ON CONFLICT (user_id)
     DO UPDATE SET spam_count = blacklist.spam_count + 1, reason = $3`,
    [userId, pageId, reason]
  );
}

async function isBlacklisted(userId) {
  const res = await pool.query(
    'SELECT 1 FROM blacklist WHERE user_id = $1',
    [userId]
  );
  return res.rows.length > 0;
}

module.exports = { init, updateStatus, getSpamCount, addToBlacklist, isBlacklisted };
