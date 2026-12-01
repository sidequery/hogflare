import { PostHog } from 'posthog-node-v6';

const client = new PostHog('phc_sdk_v6', { host: process.env.HOGFLARE_HOST });
client.capture({
  distinctId: 'v6-user',
  event: 'checkout_completed',
  uuid: '019a0000-0000-7000-8000-000000000001',
  properties: { total: 42 },
});
client.captureAi({
  distinctId: 'v6-user',
  event: '$ai_generation',
  uuid: '019a0000-0000-7000-8000-000000000002',
  properties: { $ai_model: 'test-model' },
});
await client.shutdown();
