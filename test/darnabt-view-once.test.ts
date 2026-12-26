import assert from 'node:assert/strict';
import { test } from 'node:test';

import { generateWAMessageContent, generateWAMessageFromContent, prepareWAMessageMedia, proto } from 'baileys';
import sharp from 'sharp';

import { BaileysStartupService } from '../src/api/integrations/channel/whatsapp/whatsapp.baileys.service';
import { isViewOnceImage, viewOnceRefusal, viewOnceWithoutPicture } from '../src/utils/darnabt-view-once';

const JID = '962700000000@s.whatsapp.net';
const upload = async () => ({ mediaUrl: 'https://mmg.whatsapp.net/x', directPath: '/v/x' });
const picture = () =>
  sharp({ create: { width: 40, height: 30, channels: 3, background: '#267' } })
    .jpeg()
    .toBuffer();

/** The real service methods on a stand-in: no socket, no database, no network. */
async function send(data: Record<string, unknown>) {
  const out = { relayed: [] as any[], shortcut: [] as any[], stored: [] as any[], webhook: [] as any[], logs: [] as any[] };
  const log = (x: unknown) => out.logs.push(x);
  const me: any = Object.create(BaileysStartupService.prototype);
  const set = (o: Record<string, unknown>) => {
    for (const [k, value] of Object.entries(o)) Object.defineProperty(me, k, { value, writable: true, configurable: true });
  };
  set({
    logger: { verbose: log, info: log, log, warn: log, error: log },
    instance: { id: 'i', name: 'test', wuid: '962711111111@s.whatsapp.net' },
    instanceId: 'i',
    localWebhook: { enabled: true, webhookBase64: true },
    localChatwoot: { enabled: false },
    configService: {
      get: (k: string) => (k === 'DATABASE' ? { SAVE_DATA: { NEW_MESSAGE: true } } : k === 'S3' ? { ENABLE: true } : {}),
    },
    prismaRepository: { message: { create: async ({ data: d }: any) => (out.stored.push(d), { id: 'm' }) } },
    whatsappNumber: async () => [{ exists: true, jid: JID }],
    sendDataWebhook: (_e: string, d: unknown) => out.webhook.push(d),
    viewOnceRetryCache: new Map(),
    client: {
      user: { id: '962711111111:1@s.whatsapp.net' },
      waUploadToServer: upload,
      relayMessage: async (jid: string, message: any, opts: any) => (out.relayed.push({ jid, message, opts }), opts.messageId),
      sendMessage: async (jid: string, content: any) => {
        out.shortcut.push(content);
        return generateWAMessageFromContent(jid, content.forward.message, { userJid: JID });
      },
    },
  });
  const answer = await me.mediaMessage({ number: '962700000000', ...data }).catch((e: unknown) => e);
  return { ...out, answer, me };
}
const wire = (m: any) => proto.Message.toObject(proto.Message.decode(proto.Message.encode(m).finish()));
// Baileys sometimes reads a tiny picture before it is on disk and then leaves these three out (any image, not only ours)
const SOMETIMES = ['jpegThumbnail', 'width', 'height'];
const keysOf = (m: object) =>
  Object.keys(m)
    .filter((k) => !SOMETIMES.includes(k))
    .sort();
const media = async () => (await picture()).toString('base64');

test('the wire shape is the one Baileys builds itself for { image, viewOnce: true }', async () => {
  const own: any = wire(await generateWAMessageContent({ image: await picture(), viewOnce: true, caption: 'c' }, { upload } as any));
  const { relayed, shortcut } = await send({ mediatype: 'image', media: await media(), viewOnce: true, caption: 'c' });
  assert.equal(shortcut.length, 0);
  assert.equal(relayed.length, 1);
  const ours: any = wire(relayed[0].message);
  assert.deepEqual(Object.keys(ours), ['viewOnceMessage']);
  assert.deepEqual(Object.keys(own), ['viewOnceMessage']);
  const a = ours.viewOnceMessage.message.imageMessage;
  const b = own.viewOnceMessage.message.imageMessage;
  assert.deepEqual(keysOf(a), keysOf(b));
  assert.equal(a.viewOnce, true);
  assert.equal(b.viewOnce, true);
  assert.equal(a.caption, 'c');
  assert.equal(a.mediaKey.length, 32);
});

test('database, webhook, answer and log never carry the picture', async () => {
  const r = await send({ mediatype: 'image', media: await media(), viewOnce: true, caption: 'c' });
  assert.equal(r.stored.length, 1);
  assert.equal(r.webhook.length, 1);
  for (const seen of [r.stored[0], r.webhook[0], r.answer]) {
    assert.deepEqual(seen.message, {
      viewOnceMessage: { message: { imageMessage: { mimetype: 'image/jpeg', caption: 'c', viewOnce: true } } },
    });
    assert.equal(seen.messageType, 'viewOnceMessage');
    assert.equal(seen.key.id, r.relayed[0].opts.messageId);
    assert.equal(seen.key.fromMe, true);
  }
  assert.doesNotMatch(JSON.stringify([r.stored, r.webhook, r.answer, r.logs]), /mediaKey|jpegThumbnail|directPath|mmg\.whatsapp|base64/i);
});

test('a phone that asks again gets the full photo from memory', async () => {
  const r = await send({ mediatype: 'image', media: await media(), viewOnce: true });
  const kept = r.me.viewOnceRetryCache.get(r.relayed[0].opts.messageId);
  assert.ok(kept.viewOnceMessage.message.imageMessage.mediaKey);
});

test('a reply keeps its quote inside the one-time photo', async () => {
  const quoted = { key: { remoteJid: JID, fromMe: false, id: 'Q1' }, message: { conversation: 'hi' } };
  const r = await send({ mediatype: 'image', media: await media(), viewOnce: true, quoted });
  assert.equal(r.relayed[0].message.viewOnceMessage.message.imageMessage.contextInfo.stanzaId, 'Q1');
});

test('an ordinary image goes exactly as before', async () => {
  const { relayed, shortcut } = await send({ mediatype: 'image', media: await media(), caption: 'c' });
  assert.equal(relayed.length, 0);
  assert.equal(shortcut.length, 1);
  // contextInfo is what the service adds to every ordinary private send, today as before
  const { contextInfo, ...sent } = shortcut[0].forward.message;
  assert.ok(contextInfo);
  assert.deepEqual(Object.keys(sent), ['imageMessage']);
  assert.equal('viewOnce' in sent.imageMessage, false);
  // the same message the old code built: prepare -> caption, mimetype, fileName -> generate
  const old: any = await prepareWAMessageMedia({ image: await sharp(await picture()).jpeg().toBuffer() }, { upload } as any);
  Object.assign(old.imageMessage, { caption: 'c', mimetype: 'image/jpeg', fileName: 'image.jpg' });
  const now: any = wire(sent);
  const was: any = wire({ imageMessage: { ...old.imageMessage } });
  for (const k of ['mediaKey', 'fileEncSha256', 'mediaKeyTimestamp']) assert.ok(now.imageMessage[k]);
  for (const k of ['mediaKey', 'fileEncSha256', 'mediaKeyTimestamp', ...SOMETIMES]) {
    delete now.imageMessage[k]; // random per send
    delete was.imageMessage[k];
  }
  assert.deepEqual(now, was);
});

test('refused rather than sent as an ordinary file', async () => {
  assert.equal(viewOnceRefusal({ mediatype: 'video' }, undefined), null);
  assert.match(viewOnceRefusal({ viewOnce: true, mediatype: 'video' }, 'WHATSAPP-BAILEYS')!, /only for images/);
  assert.match(viewOnceRefusal({ viewOnce: true, mediatype: 'image' }, 'WHATSAPP-BUSINESS')!, /only for WhatsApp Baileys/);
  assert.equal(viewOnceRefusal({ viewOnce: true, mediatype: 'image' }, 'WHATSAPP-BAILEYS'), null);
  const r = await send({ mediatype: 'document', media: await media(), fileName: 'a.pdf', viewOnce: true });
  assert.ok(r.answer instanceof Error || r.answer?.status >= 400);
  assert.equal(r.relayed.length + r.shortcut.length, 0);
});

test('a buttons message (same wrapper, no image) is not taken for a one-time photo', () => {
  assert.equal(isViewOnceImage({ viewOnceMessage: { message: { interactiveMessage: {} } } }), false);
  assert.deepEqual(viewOnceWithoutPicture(null), { viewOnceMessage: { message: { imageMessage: { viewOnce: true } } } });
});
