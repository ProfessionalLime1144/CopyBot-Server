import { createDecipheriv } from 'node:crypto';

export const rosterContext = 'copybot-render-wallet-roster-v1';
const maxRosterAgeMs = 10 * 60_000;

export function openWalletRoster(envelope, key, now = Date.now()) {
  if (envelope?.version !== 1 || typeof envelope.nonce !== 'string'
    || typeof envelope.tag !== 'string' || typeof envelope.data !== 'string'
    || envelope.data.length > 65_536) throw Error('Invalid roster envelope');
  const nonce = Buffer.from(envelope.nonce, 'base64url');
  const tag = Buffer.from(envelope.tag, 'base64url');
  if (nonce.length !== 12 || tag.length !== 16) throw Error('Invalid roster encryption parameters');
  const cipher = createDecipheriv('aes-256-gcm', key, nonce);
  cipher.setAAD(Buffer.from(rosterContext));
  cipher.setAuthTag(tag);
  const data = JSON.parse(Buffer.concat([cipher.update(Buffer.from(envelope.data, 'base64url')), cipher.final()]));
  if (!Number.isSafeInteger(data.at) || data.at > now + 30_000 || now - data.at > maxRosterAgeMs || !Array.isArray(data.wallets)) {
    throw Error('Roster update is stale or invalid');
  }
  return data;
}

export function createRotatingWalletRoster(initial, { limit = 100, idleMs = 86_400_000,
  noCandidateMs = 172_800_000, rotationCooldownMs = 21_600_000, now = Date.now } = {}) {
  let pool = [...initial], lastAt = now(), coveredMs = 0, wasReady = false, rotations = 0;
  const active = new Map(), retired = new Map();

  function admit(wallet) {
    active.set(wallet, { lastSwap: coveredMs, lastCandidate: coveredMs });
  }

  function startOrder(wallets) {
    if (wallets.length <= limit) return [...wallets];
    // Different start days sample different wallets when the host loses its local state.
    const start = ((Math.floor(now() / 86_400_000) % wallets.length) * limit) % wallets.length;
    return [...wallets.slice(start), ...wallets.slice(0, start)];
  }
  pool = startOrder(pool);
  for (const wallet of pool.slice(0, limit)) admit(wallet);

  function applyPool(wallets, { initial = false } = {}) {
    pool = initial ? startOrder(wallets) : [...wallets];
    if (initial) active.clear();
    const allowed = new Set(pool);
    for (const wallet of active.keys()) if (!allowed.has(wallet)) active.delete(wallet);
    for (const wallet of retired.keys()) if (!allowed.has(wallet)) retired.delete(wallet);
    for (const wallet of pool) {
      if (active.size >= limit) break;
      if (!active.has(wallet)) admit(wallet);
    }
  }

  return {
    wallets: () => [...active.keys()],
    contains: wallet => active.has(wallet),
    applyPool,
    tick(ready) {
      const at = now();
      const elapsed = at - lastAt;
      if (ready && wasReady && elapsed > 0 && elapsed <= 2500) coveredMs += elapsed;
      lastAt = at;
      wasReady = ready;
    },
    record(wallet, candidate = false) {
      const state = active.get(wallet);
      if (!state) return;
      state.lastSwap = coveredMs;
      if (candidate) state.lastCandidate = coveredMs;
    },
    rotate(maxChanges = 10) {
      const at = now();
      const replacements = pool.filter(wallet => !active.has(wallet)
        && (!retired.has(wallet) || at - retired.get(wallet) >= rotationCooldownMs))
        .sort((a, b) => (retired.get(a) ?? 0) - (retired.get(b) ?? 0));
      let changes = 0;
      for (const [wallet, state] of active) {
        if (changes >= maxChanges || !replacements.length) break;
        if (coveredMs - state.lastSwap < idleMs && coveredMs - state.lastCandidate < noCandidateMs) continue;
        const replacement = replacements.shift();
        active.delete(wallet);
        retired.set(wallet, at);
        admit(replacement);
        changes++;
      }
      rotations += changes;
      return changes;
    },
    health: () => ({ active: active.size, reserve: Math.max(0, pool.length - active.size), rotations,
      coveredMinutes: Math.floor(coveredMs / 60_000) }),
  };
}
