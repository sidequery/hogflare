const assert = require('node:assert/strict');
const { setTimeout: delay } = require('node:timers/promises');

const [, , host, sdkPackage] = process.argv;
const { PostHog } = require(sdkPackage);
const project = 'phc_local_flag_evaluation';
const secret = 'phx_local_flag_evaluation';
const rotatedSecret = 'phx_rotated_local_flag_evaluation';
const legacy = sdkPackage.endsWith('-v4');
const path = legacy ? '/api/feature_flag/local_evaluation' : '/flags/definitions';
const authOption = sdkPackage.endsWith('-v6') ? 'secretKey' : 'personalApiKey';
const local = { onlyEvaluateLocally: true, sendFeatureFlagEvents: false };
const silent = { sendFeatureFlagEvents: false };

async function request(path, method = 'GET') {
  const response = await fetch(host + path, { method });
  assert.equal(response.status, 200);
  return response;
}

async function logs() {
  const response = await request('/test/requests');
  return response.json();
}

async function waitUntil(condition) {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await delay(100);
  }
  assert.fail('Timed out waiting for the Node flag poller');
}

function makeClient(key) {
  const client = new PostHog(project, {
    host, [authOption]: key, featureFlagsPollingInterval: 200, fetchRetryCount: 0,
  });
  client.on('error', (error) => {
    if (!/(API key|secret key) is invalid/i.test(error.message)) console.error(error);
  });
  return client;
}

async function main() {
  const client = makeClient(secret);
  try {
    await waitUntil(async () => (await logs()).some(([method, target, status]) =>
      method === 'GET' && target.replace(/\/$/, '') === path && status === 200));
    await waitUntil(async () => await client.getFeatureFlag('published', 'user', local) === true);
    assert.deepEqual(await client.getFeatureFlagPayload('published', 'user', true, local), { message: 'enabled' });
    const before = (await logs()).length;
    const samples = await (await request('/test/reference')).json();
    let index = 0;
    for (const [company, [variant, payload, sample]] of Object.entries(samples)) {
      const groups = { company };
      const distinctId = `user-${index++}`;
      assert.equal(await client.getFeatureFlag('release', distinctId, { ...silent, groups }), variant);
      assert.deepEqual(await client.getFeatureFlagPayload('release', distinctId, variant, { ...local, groups }), payload);
      assert.equal(await client.getFeatureFlag('sample', distinctId, { ...silent, groups }), sample);
    }
    assert.equal(await client.getFeatureFlag('company-key', 'user', {
      ...silent, groups: { company: 'new-company' },
    }), true);
    assert.equal(await client.getFeatureFlag('company-plan', 'user', {
      ...silent, groups: { company: 'acme' }, groupProperties: { company: { plan: 'enterprise' } },
    }), true);
    assert.equal(await client.getFeatureFlag('person-plan', 'user', {
      ...silent, personProperties: { plan: 'Pro' },
    }), true);
    assert.equal(await client.getFeatureFlag('workspace-plan', 'user', {
      ...silent, groups: { workspace: 'corp' }, groupProperties: { workspace: { tier: 'business' } },
    }), true);
    if (sdkPackage.endsWith('-v6')) {
      const snapshot = await client.evaluateFlags('user', { flagKeys: ['published', 'company-key'],
        groups: { company: 'new-company' } });
      assert.equal(snapshot.isEnabled('company-key', silent), true);
      assert.deepEqual(snapshot.getFlagPayload('published'), { message: 'enabled' });
    }
    assert.ok((await logs()).slice(before).every(([method, target]) =>
      method === 'GET' && target.replace(/\/$/, '') === path));

    const beforeFallback = (await logs()).length;
    assert.equal(await client.getFeatureFlag('company-plan', 'user', {
      ...silent, groups: { company: 'acme' },
    }), true);
    assert.equal(await client.getFeatureFlag('conditional-variants', 'user', {
      ...silent, groups: { company: 'acme' },
    }), 'pilot');
    assert.equal(await client.getFeatureFlag('early-exit', 'user', silent), false);
    assert.equal(await client.getFeatureFlag('unsupported-filter', 'user', {
      ...silent, personProperties: { plan: 'enterprise' },
    }), true);
    const all = await client.getAllFlags('user', {
      personProperties: { plan: 'enterprise' }, groups: { company: 'acme' },
    });
    assert.equal(all['unsupported-filter'], true);
    assert.ok((await logs()).slice(beforeFallback).filter(([method, target]) =>
      method === 'POST' && ['/flags', '/decide'].includes(target.replace(/\/$/, ''))).length >= 5);

    if (!legacy) {
      await waitUntil(async () => (await logs()).some(([method, target, status, conditional]) =>
        method === 'GET' && target === path && status === 304 && conditional));
    }
    await request('/test/publish', 'POST');
    await waitUntil(async () => await client.getFeatureFlag('published', 'user', local) === false);
    await request('/test/rotate', 'POST');
    await waitUntil(async () => (await logs()).some(([method, target, status]) =>
      method === 'GET' && target.replace(/\/$/, '') === path && status === 401));
    const rotated = makeClient(rotatedSecret);
    try {
      await waitUntil(async () => await rotated.getFeatureFlag('published', 'user', local) === false);
      assert.equal(await rotated.getFeatureFlag('company-key', 'user', {
        ...local, groups: { company: 'new-company' },
      }), true);
    } finally {
      await rotated.shutdown();
    }
  } finally {
    await client.shutdown();
  }
  console.log(`${sdkPackage} evaluated locally, fell back remotely, and refreshed or denied definitions as expected.`);
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
