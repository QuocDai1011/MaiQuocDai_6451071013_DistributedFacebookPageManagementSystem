const { kafka } = require('../lib/kafka');
const { analyzeWithAI } = require('../lib/ai');
const { publishToKafka } = require('../lib/kafka');
const db = require('../lib/db');

const consumer = kafka.consumer({ groupId: 'core-service-group' });

async function startConsumer() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'raw_events', fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value.toString());
      await processEvent(event);
    },
  });

  console.log('Core service consumer started, listening on raw_events...');
}

async function processEvent(event) {
  await db.updateStatus(event.event_id, 'processing');

  try {
    // Kiểm tra blacklist trước
    if (event.user_id && await db.isBlacklisted(event.user_id)) {
      console.log(`User ${event.user_id} is blacklisted, skipping.`);
      await db.updateStatus(event.event_id, 'skipped_blacklist');
      return;
    }

    const spamResult = checkSpam(event.content);

    if (spamResult.isHardSpam) {
      await handleSpam(event, spamResult);
      return;
    }

    const aiResult = await analyzeWithAI(event.content);
    const decision = makeDecision(spamResult, aiResult);

    await executeDecision(event, decision, aiResult);
    await db.updateStatus(event.event_id, 'processed', { aiResult, decision });

  } catch (err) {
    console.error('Processing failed:', err.message);
    await db.updateStatus(event.event_id, 'failed', { error: err.message });
    await publishToKafka('send_failed', {
      ...event,
      error: err.message,
      retry_count: 0,
    });
  }
}

function checkSpam(content) {
  const hasLink = /https?:\/\/\S+/i.test(content);
  const isRepeat = /(.{5,})\1{2,}/.test(content);
  const hasExcessiveEmoji = (content.match(/[\u{1F300}-\u{1FFFF}]/gu) || []).length > 10;

  return {
    isSpam: hasLink || isRepeat || hasExcessiveEmoji,
    isHardSpam: hasLink && isRepeat,
    reasons: [hasLink && 'link', isRepeat && 'repeat', hasExcessiveEmoji && 'emoji']
      .filter(Boolean),
  };
}

async function handleSpam(event, spamResult) {
  console.log(`Hard spam detected for event ${event.event_id}:`, spamResult.reasons);

  // Đếm số lần spam của user trong 24h
  const spamCount = event.user_id
    ? await db.getSpamCount(event.user_id, event.page_id, 24)
    : 0;

  if (spamCount >= 3) {
    // Spam lặp lại >= 3 lần → blacklist
    if (event.user_id) {
      await db.addToBlacklist(event.user_id, event.page_id, spamResult.reasons.join(','));
      console.log(`User ${event.user_id} added to blacklist`);
    }
    await db.updateStatus(event.event_id, 'blacklisted', { spamResult });
  } else {
    // Spam nhẹ hoặc lần đầu → ẩn và đưa vào hàng chờ review
    await publishToKafka('dead_letter', {
      ...event,
      reason: 'hard_spam',
      spam_reasons: spamResult.reasons,
    });
    await db.updateStatus(event.event_id, 'hidden_queued', { spamResult });
    console.log(`Event ${event.event_id} hidden and queued for review`);
  }
}

function makeDecision(spam, ai) {
  if (spam.isHardSpam) return { action: 'hide_and_queue' };
  if (spam.isSpam) return { action: 'hide' };
  if (ai.sentiment === 'tiêu_cực' && ai.intent === 'khiếu_nại') {
    return { action: 'auto_reply', template: 'support' };
  }
  if (ai.intent === 'hỏi_giá') {
    return { action: 'auto_reply', template: 'price' };
  }
  return { action: 'log_only' };
}

async function executeDecision(event, decision, aiResult) {
  console.log(`Decision for event ${event.event_id}: ${decision.action}`);

  switch (decision.action) {
    case 'hide':
      // Spam nhẹ → ẩn bình luận (gọi Facebook API nếu cần)
      console.log(`Hiding comment for event ${event.event_id}`);
      break;

    case 'hide_and_queue':
      // Hard spam → ẩn và đưa vào dead_letter để admin review
      await publishToKafka('dead_letter', {
        ...event,
        reason: 'spam',
        ai_result: aiResult,
      });
      console.log(`Event ${event.event_id} hidden and queued for manual review`);
      break;

    case 'auto_reply':
      // Tự động trả lời theo template
      console.log(`Auto-reply with template "${decision.template}" for event ${event.event_id}`);
      // TODO: Gọi Facebook Graph API để reply comment/message
      break;

    case 'log_only':
    default:
      console.log(`Event ${event.event_id} logged only (intent: ${aiResult?.intent}, sentiment: ${aiResult?.sentiment})`);
      break;
  }
}

module.exports = { startConsumer };
