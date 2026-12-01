import { createRequire } from 'node:module';

// Use the repository's versioned SDK suite so operators exercise the same client as CI.
const requireFromSuite = createRequire(new URL('../tests/js_client/package.json', import.meta.url));
const { PostHog } = requireFromSuite('posthog-node');
const [host, distinctId, event, session, occurredAt] = process.argv.slice(2);
const client = new PostHog(process.env.HOGFLARE_PROJECT_KEY, { host, flushAt: 1, fetchRetryCount: 0 });
let failure;
client.on('error', error => { failure = error; });
client.capture({ distinctId, event, timestamp: new Date(occurredAt), properties: { $session_id: session, synthetic: true } });
await client.shutdown();
if (failure) throw new Error('PostHog SDK reported a capture failure');
