// Runs on the patched node_modules/baileys (CI applies Docker/scripts/patch-baileys-*.js first).
import assert from 'node:assert/strict';
import { createCipheriv, createDecipheriv, hkdfSync, randomBytes } from 'node:crypto';
import { test } from 'node:test';

import { getContentType, proto } from 'baileys';
import { decryptMessageNode } from '../node_modules/baileys/lib/Utils/decode-wa-message.js';

const ME = '962700000000@s.whatsapp.net';
const ME_LID = '111@lid';
const logger = { error() {}, debug() {}, warn() {}, info() {}, trace() {}, child() { return this; } };
const pad = (b) => Buffer.concat([b, Buffer.alloc(4, 4)]);

async function decode(message, { group = false, from = ME } = {}) {
  const buf = pad(Buffer.from(proto.Message.encode(proto.Message.create(message)).finish()));
  const calls = [];
  const repository = {
    decryptMessage: async () => (calls.push('decryptMessage'), buf),
    decryptGroupMessage: async () => (calls.push('decryptGroupMessage'), buf),
    processSenderKeyDistributionMessage: async () => calls.push('skdm'),
    lidMapping: { getLIDForPN: async () => null, storeLIDPNMappings: async () => {} },
  };
  const attrs = group
    ? { id: 'M1', from: '120363000000000000@g.us', participant: ME, t: '1764500000', type: 'text' }
    : from === ME
      ? { id: 'M1', from: ME, recipient: '962711111111@s.whatsapp.net', t: '1764500000', type: 'text' }
      : { id: 'M1', from, t: '1764500000', type: 'text' };
  const stanza = { tag: 'message', attrs, content: [{ tag: 'enc', attrs: { type: group ? 'skmsg' : 'msg', v: '2' }, content: new Uint8Array([1]) }] };
  const node = decryptMessageNode(stanza, ME, ME_LID, repository, logger);
  await node.decrypt();
  return { msg: node.fullMessage, calls };
}
const dsm = (inner, outer = {}) => ({ deviceSentMessage: { destinationJid: '962711111111@s.whatsapp.net', message: inner }, ...outer });

test('own private message: the wrapper secret reaches the message, type stays text', async () => {
  const secret = randomBytes(32);
  const { msg } = await decode(dsm({ conversation: 'hi' }, { messageContextInfo: { messageSecret: secret } }));
  assert.equal(msg.message.conversation, 'hi');
  assert.equal(Buffer.from(msg.message.messageContextInfo.messageSecret).equals(secret), true);
  assert.equal(getContentType(msg.message), 'conversation');
  assert.equal(msg.key.fromMe, true);
  assert.equal(msg.message.deviceSentMessage == null, true);
});
test('an inner secret is never replaced', async () => {
  const inner = randomBytes(32);
  const { msg } = await decode(dsm({ conversation: 'hi', messageContextInfo: { messageSecret: inner } }, { messageContextInfo: { messageSecret: randomBytes(32) } }));
  assert.equal(Buffer.from(msg.message.messageContextInfo.messageSecret).equals(inner), true);
});
test('inner context without a secret keeps its other fields', async () => {
  const secret = randomBytes(32);
  const { msg } = await decode(dsm({ conversation: 'hi', messageContextInfo: { messageAddOnDurationInSecs: 7 } }, { messageContextInfo: { messageSecret: secret } }));
  assert.equal(msg.message.messageContextInfo.messageAddOnDurationInSecs, 7);
  assert.equal(Buffer.from(msg.message.messageContextInfo.messageSecret).equals(secret), true);
});
test('only the secret is copied from the wrapper', async () => {
  const { msg } = await decode(dsm({ conversation: 'hi' }, { messageContextInfo: { messageSecret: randomBytes(32), messageAddOnDurationInSecs: 9 } }));
  assert.deepEqual(Object.keys(proto.MessageContextInfo.toObject(msg.message.messageContextInfo)), ['messageSecret']);
});
test('wrapper without a secret changes nothing', async () => {
  const { msg } = await decode(dsm({ conversation: 'hi' }));
  assert.deepEqual(proto.Message.toObject(msg.message), { conversation: 'hi' });
});
test('image sent from the phone stays an image and keeps the secret', async () => {
  const { msg } = await decode(dsm({ imageMessage: { caption: 'c', mimetype: 'image/jpeg' } }, { messageContextInfo: { messageSecret: randomBytes(32) } }));
  assert.equal(getContentType(msg.message), 'imageMessage');
  assert.equal(msg.message.messageContextInfo.messageSecret.length, 32);
});
test('group and received messages are untouched', async () => {
  const secret = randomBytes(32);
  for (const o of [{ group: true }, { from: '962711111111@s.whatsapp.net' }]) {
    const { msg } = await decode({ conversation: 'x', messageContextInfo: { messageSecret: secret } }, o);
    assert.equal(msg.message.conversation, 'x');
    assert.equal(Buffer.from(msg.message.messageContextInfo.messageSecret).equals(secret), true);
  }
});
test('no extra work: one decrypt per message', async () => {
  const { calls } = await decode(dsm({ conversation: 'hi' }, { messageContextInfo: { messageSecret: randomBytes(32) } }));
  assert.deepEqual(calls, ['decryptMessage']);
});
test('JSON carries the secret the way the webhook sends it', async () => {
  const secret = randomBytes(32);
  const { msg } = await decode(dsm({ conversation: 'hi' }, { messageContextInfo: { messageSecret: secret } }));
  const j = JSON.parse(JSON.stringify(msg.message));
  const s = j.messageContextInfo.messageSecret;
  const back = typeof s === 'string' ? Buffer.from(s, 'base64') : Buffer.from(Object.values(s.data ?? s));
  assert.equal(back.equals(secret), true);
  assert.ok(JSON.stringify(j.messageContextInfo).length < 400);
});
test('the carried secret opens an encrypted edit (same scheme as Nawah)', async () => {
  const secret = randomBytes(32);
  const { msg } = await decode(dsm({ conversation: 'old' }, { messageContextInfo: { messageSecret: secret } }));
  const key = (s) => Buffer.from(hkdfSync('sha256', s, Buffer.alloc(32), Buffer.from(`M1${ME_LID}${ME_LID}Message Edit`), 32));
  const iv = randomBytes(12);
  const c = createCipheriv('aes-256-gcm', key(secret), iv);
  const enc = Buffer.concat([c.update(proto.Message.encode({ protocolMessage: { type: 14, editedMessage: { conversation: 'new' } } }).finish()), c.final(), c.getAuthTag()]);
  const d = createDecipheriv('aes-256-gcm', key(Buffer.from(msg.message.messageContextInfo.messageSecret)), iv);
  d.setAuthTag(enc.subarray(-16));
  const plain = proto.Message.decode(Buffer.concat([d.update(enc.subarray(0, -16)), d.final()]));
  assert.equal(plain.protocolMessage.editedMessage.conversation, 'new');
});
test('our own encrypted edit names our own LID; nothing else does', async () => {
  const sec = { secretEncryptedMessage: { secretEncType: 2, encPayload: randomBytes(40), encIv: randomBytes(12), targetMessageKey: { id: 'M0', remoteJid: '222@lid', fromMe: true } } };
  assert.equal((await decode(dsm(sec))).msg.key.senderLid, ME_LID);
  assert.equal((await decode(dsm({ conversation: 'hi' }))).msg.key.senderLid, undefined);
  assert.equal((await decode(sec, { from: '962711111111@s.whatsapp.net' })).msg.key.senderLid, undefined);
});
