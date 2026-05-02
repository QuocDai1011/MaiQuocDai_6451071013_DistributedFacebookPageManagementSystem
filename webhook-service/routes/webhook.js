const express = require('express');
const crypto = require('crypto');
const { publishToKafka } = require('../lib/kafka');
const router = express.Router();

router.get('/', (req, res) => {
  const mode = req.query['hub.mode'];
  const token = req.query['hub.verify_token'];
  const challenge = req.query['hub.challenge'];

  if (mode === 'subscribe' && token === process.env.FB_VERIFY_TOKEN) {
    console.log('Webhook verified by Facebook');
    return res.status(200).send(challenge);
  }
  res.sendStatus(403);
});

router.post('/', async (req, res) => {
  const signature = req.headers['x-hub-signature-256'];
  const rawBody = req.body;

  if (!verifySignature(rawBody, signature)) {
    return res.sendStatus(403);
  }

  const body = JSON.parse(rawBody.toString());

  if (body.object === 'page') {
    for (const entry of body.entry) {
      for (const event of entry.changes || []) {
        const normalized = normalizeEvent(event, entry.id);
        await publishToKafka('raw_events', normalized);
      }
    }
  }

  res.sendStatus(200);
});

function verifySignature(rawBody, signature) {
  if (!signature) return false;
  const expected = crypto
    .createHmac('sha256', process.env.FB_APP_SECRET)
    .update(rawBody)
    .digest('hex');
  return `sha256=${expected}` === signature;
}

function normalizeEvent(event, pageId) {
  const value = event.value || {};
  return {
    event_id: `${pageId}_${Date.now()}_${Math.random()}`,
    event_type: event.field,
    source_id: value.post_id || value.message_id || null,
    page_id: pageId,
    user_id: value.from?.id || null,
    user_name: value.from?.name || null,
    content: value.message || value.comment_text || '',
    timestamp: new Date().toISOString(),
    raw_payload: event,
  };
}

module.exports = router;