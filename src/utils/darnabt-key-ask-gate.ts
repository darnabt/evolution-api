// darnabt 1127wb F3: the app-state heal asks our phone for keys at most once per 6 h per number, and only
// when a key id goes bad that was never asked about before. Kept per instance name at module level, so a
// reconnect (or a new service object for the same number) does not reset it. A process restart does (≤ 1 extra ask).
export const KEY_ASK_EVERY_MS = 6 * 60 * 60_000;

type GateState = { lastAsk: number; asked: Set<string> };
const gates = new Map<string, GateState>();

export function keyAskDecision(
  instance: string,
  badIds: string[],
  now = Date.now(),
): { ask: boolean; newIds: string[]; reason: string } {
  const g = gates.get(instance) ?? { lastAsk: 0, asked: new Set<string>() };
  const newIds = badIds.filter((id) => !g.asked.has(id));
  if (!newIds.length) return { ask: false, newIds, reason: 'every bad key id was already asked about' };
  if (g.lastAsk && now - g.lastAsk < KEY_ASK_EVERY_MS)
    return { ask: false, newIds, reason: `last key ask ${Math.round((now - g.lastAsk) / 60_000)} min ago (< 6 h)` };
  return { ask: true, newIds, reason: 'new key id(s) and no ask in 6 h' };
}

export function recordKeyAsk(instance: string, ids: string[], now = Date.now()) {
  const g = gates.get(instance) ?? { lastAsk: 0, asked: new Set<string>() };
  g.lastAsk = now;
  ids.forEach((id) => g.asked.add(id));
  gates.set(instance, g);
}

export function resetKeyAskGates() {
  gates.clear();
}
