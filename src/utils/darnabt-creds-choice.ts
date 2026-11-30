// darnabt 1127wb F1: pure creds choice (DB row > creds.json mirror > new). No imports, so tests load it alone.
export function chooseCreds(
  saved: { found: boolean; creds?: any },
  mirror: any,
): { source: 'db' | 'mirror' | 'new'; creds?: any } {
  if (saved.found) {
    if (!saved.creds) throw new Error('saved creds found but empty');
    return { source: 'db', creds: saved.creds };
  }
  if (mirror) return { source: 'mirror', creds: mirror };
  return { source: 'new' };
}
