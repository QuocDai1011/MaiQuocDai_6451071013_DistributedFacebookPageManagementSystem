require('dotenv').config();
const axios = require('axios');

async function subscribePageWebhook() {
  const pageId = process.env.FB_PAGE_ID;
  const pageToken = process.env.FB_PAGE_TOKEN;

  const res = await axios.post(
    `https://graph.facebook.com/v19.0/${pageId}/subscribed_apps`,
    {
      subscribed_fields: ['feed', 'messages'],
      access_token: pageToken,
    }
  );
  console.log('Subscription result:', res.data);
}

subscribePageWebhook()
  .then(() => process.exit(0))
  .catch(err => {
    console.error(err.response?.data || err.message);
    process.exit(1);
  });