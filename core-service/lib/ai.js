const axios = require('axios');

const GEMINI_MODEL = process.env.GEMINI_MODEL || 'gemini-1.5-flash';
const MAX_RETRIES = 3;
const RETRY_DELAY_MS = 2000;

// Kết quả fallback khi AI không phân tích được
const FALLBACK_RESULT = {
  intent: 'khác',
  sentiment: 'trung_tính',
  confidence: 0,
  fallback: true,
};

async function analyzeWithAI(content, retryCount = 0) {
  if (!process.env.GEMINI_API_KEY) {
    console.warn('GEMINI_API_KEY not set, using fallback result');
    return FALLBACK_RESULT;
  }

  const prompt = `Phân tích comment sau và trả về JSON hợp lệ.
Không giải thích gì thêm, chỉ JSON thuần (không có markdown, không có backtick).

Comment: "${content}"

Trả về đúng schema này:
{
  "intent": "hỏi_giá" | "khiếu_nại" | "khen" | "hỏi_thông_tin" | "khác",
  "sentiment": "tích_cực" | "trung_tính" | "tiêu_cực",
  "confidence": 0.0 đến 1.0
}`;

  try {
    const res = await axios.post(
      `https://generativelanguage.googleapis.com/v1beta/models/${GEMINI_MODEL}:generateContent?key=${process.env.GEMINI_API_KEY}`,
      {
        contents: [{ parts: [{ text: prompt }] }],
        generationConfig: {
          maxOutputTokens: 200,
          temperature: 0.1,
        },
      },
      {
        headers: { 'content-type': 'application/json' },
        timeout: 10000, // 10 giây timeout
        validateStatus: () => true,
      }
    );

    // Lỗi quota / rate limit → retry sau delay
    if (res.status === 429) {
      const retryAfterMs = extractRetryDelay(res.data) || RETRY_DELAY_MS * (retryCount + 1);
      if (retryCount < MAX_RETRIES) {
        console.warn(`Gemini rate limited, retrying in ${retryAfterMs}ms (attempt ${retryCount + 1}/${MAX_RETRIES})`);
        await sleep(retryAfterMs);
        return analyzeWithAI(content, retryCount + 1);
      }
      console.error('Gemini quota exhausted after retries, using fallback');
      return FALLBACK_RESULT;
    }

    // Lỗi server tạm thời → retry
    if (res.status >= 500 && retryCount < MAX_RETRIES) {
      console.warn(`Gemini server error ${res.status}, retrying (attempt ${retryCount + 1}/${MAX_RETRIES})`);
      await sleep(RETRY_DELAY_MS);
      return analyzeWithAI(content, retryCount + 1);
    }

    if (res.status !== 200) {
      const errMsg = res.data?.error?.message || 'unknown error';
      console.error(`Gemini API error ${res.status}:`, errMsg);
      throw new Error(`Gemini API ${res.status}: ${errMsg}`);
    }

    // Parse response
    const rawText = res.data?.candidates?.[0]?.content?.parts?.[0]?.text;
    if (!rawText) {
      console.error('Gemini returned empty response:', JSON.stringify(res.data));
      return FALLBACK_RESULT;
    }

    const cleaned = rawText
      .trim()
      .replace(/^```(?:json)?\s*/i, '')
      .replace(/\s*```$/, '')
      .trim();

    const parsed = JSON.parse(cleaned);

    // Validate schema
    return validateAndNormalize(parsed);

  } catch (err) {
    if (err.code === 'ECONNABORTED') {
      console.error('Gemini API timeout');
      if (retryCount < MAX_RETRIES) {
        await sleep(RETRY_DELAY_MS);
        return analyzeWithAI(content, retryCount + 1);
      }
    }
    if (err instanceof SyntaxError) {
      console.error('Gemini returned invalid JSON, using fallback');
      return FALLBACK_RESULT;
    }
    throw err;
  }
}

function validateAndNormalize(parsed) {
  const validIntents = ['hỏi_giá', 'khiếu_nại', 'khen', 'hỏi_thông_tin', 'khác'];
  const validSentiments = ['tích_cực', 'trung_tính', 'tiêu_cực'];

  return {
    intent: validIntents.includes(parsed.intent) ? parsed.intent : 'khác',
    sentiment: validSentiments.includes(parsed.sentiment) ? parsed.sentiment : 'trung_tính',
    confidence: typeof parsed.confidence === 'number'
      ? Math.min(1, Math.max(0, parsed.confidence))
      : 0.5,
  };
}

function extractRetryDelay(data) {
  // Lấy retryDelay từ error details của Gemini (dạng "41s")
  try {
    const retryInfo = data?.error?.details?.find(d => d['@type']?.includes('RetryInfo'));
    if (retryInfo?.retryDelay) {
      const seconds = parseInt(retryInfo.retryDelay.replace('s', ''), 10);
      return isNaN(seconds) ? null : seconds * 1000;
    }
  } catch (_) {}
  return null;
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

module.exports = { analyzeWithAI };
