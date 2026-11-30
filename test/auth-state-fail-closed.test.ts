import assert from 'node:assert/strict';
import { test } from 'node:test';

import { chooseCreds } from '../src/utils/darnabt-creds-choice';

test('DB row wins', () => assert.deepEqual(chooseCreds({ found: true, creds: { a: 1 } }, { b: 2 }), { source: 'db', creds: { a: 1 } }));
test('row found but empty throws (fail closed)', () => assert.throws(() => chooseCreds({ found: true }, { b: 2 })));
test('no row -> mirror restore', () => assert.deepEqual(chooseCreds({ found: false }, { b: 2 }), { source: 'mirror', creds: { b: 2 } }));
test('no row, no mirror -> new', () => assert.deepEqual(chooseCreds({ found: false }, undefined), { source: 'new' }));
