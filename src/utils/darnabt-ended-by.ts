// darnabt 1127wb F2: who ended the link, from the instance row. ownLogout = our own logout call;
// whatsapp:<code>:<tag>[:<type>] = WhatsApp closed it (e.g. whatsapp:401:conflict:device_removed). Never throws.
export function endedByFrom(row?: any): string {
  try {
    const raw = row?.disconnectionObject;
    const text = typeof raw === 'string' ? raw : JSON.stringify(raw ?? '');
    const code = row?.disconnectionReasonCode;
    if (text.includes('Log out instance')) return 'ownLogout';
    if (code) {
      const tag = /"tag":"([^"]+)"/.exec(text)?.[1] ?? '';
      const type = /"type":"([^"]+)"/.exec(text)?.[1] ?? '';
      return `whatsapp:${code}:${tag}${type ? ':' + type : ''}`;
    }
  } catch {
    // fall through
  }
  return 'unknown';
}
