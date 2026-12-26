// darnabt 2026-12-26 — a «view once» photo (WhatsApp's one-time photo). One place for its shape, so the send,
// the stored copy and the webhook can never disagree.

type AnyMessage = Record<string, any> | null | undefined;

/** How long a sent one-time photo can still be re-sent to a phone that could not decrypt it (memory only, never stored). */
export const VIEW_ONCE_RETRY_TTL_S = 24 * 60 * 60;

/** The wire shape Baileys 7.0.0-rc.9 builds for `{ image, viewOnce: true }`: the wrapper AND the flag inside. */
export function wrapViewOnceImage<T extends object>(imageMessage: T) {
  return { viewOnceMessage: { message: { imageMessage: { ...imageMessage, viewOnce: true } } } };
}

/** One of OUR one-time photos (the buttons / list messages use the same wrapper, without an image inside). */
export function isViewOnceImage(message: AnyMessage): boolean {
  return message?.viewOnceMessage?.message?.imageMessage?.viewOnce === true;
}

/**
 * What is kept in the database, sent to the webhook and answered to the caller: that a one-time photo went out, and
 * its caption. Never the thumbnail, the link, the hashes or the media key — with those anyone could open the picture.
 */
export function viewOnceWithoutPicture(message: AnyMessage) {
  const { caption, mimetype } = message?.viewOnceMessage?.message?.imageMessage ?? {};
  return wrapViewOnceImage({ ...(mimetype ? { mimetype } : {}), ...(caption ? { caption } : {}) });
}

/** The caller asked for a one-time photo we cannot send as one. It must fail, never go out as an ordinary file. */
export function viewOnceRefusal(
  data: { viewOnce?: boolean; mediatype?: string },
  integration: string | undefined,
): string | null {
  if (!data?.viewOnce) return null;
  if (data.mediatype !== 'image') return 'viewOnce is only for images';
  if (integration && integration !== 'WHATSAPP-BAILEYS') return 'viewOnce is only for WhatsApp Baileys numbers';
  return null;
}
