require('dotenv').config();
const express = require('express');
const webhookRouter = require('./routes/webhook');

const app = express();

app.use('/webhook', express.raw({ type: 'application/json' }));
app.use(express.json());
app.use('/webhook', webhookRouter);

app.listen(process.env.PORT, () => {
  console.log(`Webhook service running on :${process.env.PORT}`);
});