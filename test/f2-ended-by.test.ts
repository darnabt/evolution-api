import assert from 'node:assert/strict';
import { test } from 'node:test';

import { endedByFrom } from '../src/utils/darnabt-ended-by';

test('own logout', () => assert.equal(endedByFrom({ disconnectionObject: 'Log out instance: SalesBot' }), 'ownLogout'));
test('whatsapp device_removed', () =>
  assert.equal(
    endedByFrom({ disconnectionReasonCode: 401, disconnectionObject: { tag: 'conflict', type: 'device_removed' } }),
    'whatsapp:401:conflict:device_removed',
  ));
test('nothing -> unknown', () => assert.equal(endedByFrom(undefined), 'unknown'));
test('never throws on cyclic object', () => {
  const o: any = {};
  o.o = o;
  assert.equal(endedByFrom({ disconnectionReasonCode: 1, disconnectionObject: o }), 'unknown');
});
