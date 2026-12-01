// darnabt 2026-12-01 — a message sent from our own phone in a private chat reaches this companion wrapped
// in deviceSentMessage, and its messageContextInfo (which holds messageSecret) sits on the WRAPPER, beside
// deviceSentMessage (whatsmeow send.go builds it the same way). Baileys 7.0.0-rc.9 keeps only the inner
// message (lib/Utils/decode-wa-message.js), so the secret is lost and a later encrypted edit made on the
// phone (secretEncryptedMessage, MESSAGE_EDIT) can never be opened. Group messages are not wrapped: they keep it.
// Fix 1: when the inner message has no secret, carry the wrapper's messageSecret (32 bytes) onto it. Nothing else
// is copied. Fix 2: our own encrypted edit also names our own LID in its key (key.senderLid), because the edit key
// is derived from it and a private chat's key only names the contact. Without it Nawah searches its message table.
// In memory only: no extra request, event, webhook or database statement.
const fs = require('fs');
const path = 'node_modules/baileys/lib/Utils/decode-wa-message.js';
let src = fs.readFileSync(path, 'utf8');
if (src.includes('darnabt: keep the wrapper messageSecret')) {
  console.log('baileys dsm-secret patch: already applied');
  process.exit(0);
}
const anchor = 'msg = msg.deviceSentMessage?.message || msg;';
if (src.split(anchor).length !== 2) {
  console.error('baileys dsm-secret patch: anchor not found exactly once in ' + path + ' (Baileys changed?)');
  process.exit(1);
}
src = src.replace(
  anchor,
  '// darnabt: keep the wrapper messageSecret\n' +
    '                        const dsmInner = msg.deviceSentMessage?.message;\n' +
    '                        const dsmSecret = msg.messageContextInfo?.messageSecret;\n' +
    '                        if (dsmInner && dsmSecret?.length && !dsmInner.messageContextInfo?.messageSecret?.length) {\n' +
    '                            dsmInner.messageContextInfo = proto.MessageContextInfo.create({\n' +
    '                                ...(dsmInner.messageContextInfo || {}),\n' +
    '                                messageSecret: dsmSecret\n' +
    '                            });\n' +
    '                        }\n' +
    '                        msg = dsmInner || msg;\n' +
    '                        if (msg.secretEncryptedMessage && fullMessage.key.fromMe && meLid) {\n' +
    '                            fullMessage.key.senderLid = meLid;\n' +
    '                        }',
);
fs.writeFileSync(path, src);
console.log('baileys dsm-secret patch: applied');
