import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { KEY_ASK_EVERY_MS, keyAskDecision, recordKeyAsk, resetKeyAskGates } from '../src/utils/darnabt-key-ask-gate';

beforeEach(() => resetKeyAskGates());
test('first bad id asks', () => assert.equal(keyAskDecision('x', ['k1'], 1000).ask, true));
test('same id never asked twice', () => {
  recordKeyAsk('x', ['k1'], 1000);
  assert.equal(keyAskDecision('x', ['k1'], 1000 + KEY_ASK_EVERY_MS * 2).ask, false);
});
test('new id within 6 h waits', () => {
  recordKeyAsk('x', ['k1'], 1000);
  assert.equal(keyAskDecision('x', ['k2'], 1000 + 60_000).ask, false);
});
test('new id after 6 h asks', () => {
  recordKeyAsk('x', ['k1'], 1000);
  assert.equal(keyAskDecision('x', ['k2'], 1001 + KEY_ASK_EVERY_MS).ask, true);
});
test('gates are per instance', () => {
  recordKeyAsk('x', ['k1'], 1000);
  assert.equal(keyAskDecision('y', ['k1'], 1001).ask, true);
});
