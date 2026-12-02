import { createHmac } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import bs58 from 'bs58';
import { GrpcSubscriptionBridge } from '../src/grpcSubscriptionBridge.js';
import { fundingActions } from '../src/fundingDiscovery.js';
import { ownedTokenChanges, transactionAccountKeys, walletTradeSolDelta } from '../src/transactionBalances.js';
import { createRotatingWalletRoster, openWalletRoster } from '../src/renderWalletRoster.js';

const PUMP = '6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P';
const SOL = 'So11111111111111111111111111111111111111112';
const MAX_SIGNAL_AGE_MS = 12_000;

export function parseMonitorWallets(value, { allowEmpty = false } = {}) {
  const text = value.trim();
  const rows = text.startsWith('[') ? JSON.parse(text) : text.split(/[\s,]+/).filter(Boolean);
  if (!Array.isArray(rows) || (!allowEmpty && !rows.length) || rows.length > 500
    || rows.some(wallet => typeof wallet !== 'string' || bs58.decode(wallet).length !== 32)
    || new Set(rows).size !== rows.length) {
    throw Error('Provide a reserve of up to 500 unique Solana wallet addresses');
  }
  return rows;
}

export function pumpBuyCandidates(event, roster, minSourceSol, now = Date.now()) {
  if (event.kind !== 'transaction' || event.failed || event.result.meta.err) return [];
  const receipt = event.result;
  const chainAt = receipt.blockTime * 1000;
  if (!Number.isSafeInteger(chainAt) || now - chainAt > MAX_SIGNAL_AGE_MS || chainAt > now + 2000) return [];
  const keys = transactionAccountKeys(receipt);
  if (!keys.includes(PUMP)) return [];
  const actions = fundingActions(receipt.meta.logMessages ?? []);
  if (!actions.buy || actions.sell || actions.liquidity) return [];
  const signers = keys.slice(0, receipt.transaction.message.header.numRequiredSignatures);
  const results = [];
  for (const [index, wallet] of signers.entries()) {
    if (!roster.has(wallet)) continue;
    const spent = -walletTradeSolDelta(receipt.meta, index, wallet);
    if (!Number.isSafeInteger(spent) || spent < Math.ceil(minSourceSol * 1e9)) continue;
    const tokens = ownedTokenChanges(receipt.meta, wallet).filter(change => change.mint !== SOL && change.deltaRaw !== 0n);
    if (tokens.length !== 1 || tokens[0].preRaw !== 0n || tokens[0].deltaRaw <= 0n) continue;
    results.push({ type: 'pump_buy_candidate', wallet, mint: tokens[0].mint, signature: event.signature,
      slot: event.slot, chainAt, seenAt: event.receivedAt, sourceSpendLamports: String(spent),
      tokenReceivedRaw: String(tokens[0].deltaRaw) });
  }
  return results;
}

export function createWebhookDelivery({ endpoint, secret, fetchImpl = fetch, log = console.log }) {
  const controller = new AbortController();
  const queue = [];
  let running = 0, delivered = 0, dropped = 0, failed = 0;
  const active = new Set();
  async function deliver(signal) {
    const body = JSON.stringify(signal);
    const id = `${signal.signature}:${signal.wallet}:${signal.mint}`;
    for (let attempt = 0; attempt < 2; attempt++) {
      if (controller.signal.aborted || Date.now() - signal.chainAt >= MAX_SIGNAL_AGE_MS) { dropped++; return; }
      const time = String(Date.now());
      const signature = createHmac('sha256', secret).update(time + '.' + body).digest('hex');
      try {
        const response = await fetchImpl(endpoint, { method: 'POST', redirect: 'error', body,
          headers: { 'content-type': 'application/json', 'x-signal-id': id, 'x-signal-time': time,
            'x-signal-signature': 'sha256=' + signature },
          signal: AbortSignal.any([controller.signal, AbortSignal.timeout(2000)]) });
        await response.body?.cancel();
        if (response.ok || response.status === 409) { delivered++; return; }
        if (response.status < 500) break;
      } catch {
        if (controller.signal.aborted) return;
      }
    }
    failed++;
    log(JSON.stringify({ event: 'signal_delivery_failed', id }));
  }
  function pump() {
    while (running < 2 && queue.length && !controller.signal.aborted) {
      const signal = queue.shift();
      running++;
      const task = deliver(signal).finally(() => { active.delete(task); running--; pump(); });
      active.add(task);
    }
  }
  return {
    enqueue(signal) {
      if (queue.length >= 32) { dropped++; return; }
      queue.push(signal);
      pump();
    },
    health: () => ({ queued: queue.length, inFlight: running, delivered, dropped, failed }),
    async close() {
      controller.abort();
      queue.length = 0;
      await Promise.allSettled([...active]);
    },
  };
}

function start() {
  const token = process.env.ALLNODES_GRPC_TOKEN?.trim();
  if (!/^[a-f0-9]{64}$/i.test(token ?? '')) throw Error('Set ALLNODES_GRPC_TOKEN in the Render environment');
  const rawWallets = process.env.MONITOR_WALLETS ?? readFileSync(
    process.env.MONITOR_WALLETS_FILE ?? new URL('../wallets.json', import.meta.url), 'utf8');
  const wallets = parseMonitorWallets(rawWallets);
  const slotLimit = Number(process.env.MONITOR_MAX_WALLETS ?? 100);
  const idleHours = Number(process.env.MONITOR_IDLE_HOURS ?? 24);
  const noCandidateHours = Number(process.env.MONITOR_NO_CANDIDATE_HOURS ?? 48);
  if (!Number.isInteger(slotLimit) || slotLimit < 1 || slotLimit > 100
    || !(idleHours > 0 && idleHours <= 168) || !(noCandidateHours >= idleHours && noCandidateHours <= 336)) {
    throw Error('Invalid wallet rotation limits');
  }
  const rotation = createRotatingWalletRoster(wallets, { limit: slotLimit,
    idleMs: idleHours * 3600_000, noCandidateMs: noCandidateHours * 3600_000 });
  const roster = { has: rotation.contains };
  const rosterFeed = process.env.MONITOR_ROSTER_URL;
  const rosterSecret = process.env.MONITOR_ROSTER_KEY;
  let rosterUrl, rosterKey;
  if (rosterFeed || rosterSecret) {
    rosterUrl = rosterFeed ? new URL(rosterFeed) : null;
    if (!rosterUrl || !['http:', 'https:'].includes(rosterUrl.protocol) || rosterUrl.username
      || rosterUrl.password || rosterUrl.hash || !/^[a-f0-9]{64}$/i.test(rosterSecret ?? '')) {
      throw Error('Set MONITOR_ROSTER_URL and a 64-character MONITOR_ROSTER_KEY');
    }
    rosterKey = Buffer.from(rosterSecret, 'hex');
  }
  const minSourceSol = Number(process.env.MONITOR_MIN_SOURCE_SOL ?? 0.01);
  if (!Number.isFinite(minSourceSol) || minSourceSol <= 0 || minSourceSol > 1000) throw Error('Invalid MONITOR_MIN_SOURCE_SOL');
  const webhook = process.env.SIGNAL_WEBHOOK_URL?.trim(), secret = process.env.SIGNAL_WEBHOOK_SECRET;
  let delivery;
  if (webhook || secret) {
    const url = webhook ? new URL(webhook) : null;
    if (!url || url.protocol !== 'https:' || url.username || url.password || url.hash || !secret || secret.length < 32) {
      throw Error('Set an HTTPS SIGNAL_WEBHOOK_URL and a SIGNAL_WEBHOOK_SECRET of at least 32 characters');
    }
    delivery = createWebhookDelivery({ endpoint: url, secret });
  }
  let receipts = 0, candidates = 0, stopping = false, lastReport = 0, lastGapAt = 0, lastRotation = 0;
  let lastRosterAt = 0, nextRosterFetch = 0, rosterTask, rosterFailures = 0;
  const shutdown = new AbortController();
  const bridge = new GrpcSubscriptionBridge({ token, commitment: 'confirmed', successfulWalletOnly: true,
    requireBlockTime: true, maxBlockTimeWaitMs: 5000, maxQueue: 128, maxQueueBytes: 4 * 1024 * 1024,
    inPlaceFilters: true,
    onGap({ reason }) {
      lastGapAt = Date.now();
      console.warn(JSON.stringify({ event: 'wallet_monitor_gap', reason, at: lastGapAt }));
    },
    onEvent(event) {
      if (stopping || event.kind !== 'transaction') return;
      receipts++;
      const actions = fundingActions(event.result.meta.logMessages ?? []);
      if (!actions.liquidity && (actions.swap || actions.buy || actions.sell)) {
        const keys = transactionAccountKeys(event.result);
        for (const wallet of keys.slice(0, event.result.transaction.message.header.numRequiredSignatures)) {
          if (rotation.contains(wallet) && ownedTokenChanges(event.result.meta, wallet).some(change => change.mint !== SOL)) {
            rotation.record(wallet);
          }
        }
      }
      for (const signal of pumpBuyCandidates(event, roster, minSourceSol)) {
        candidates++;
        rotation.record(signal.wallet, true);
        console.log(JSON.stringify(signal));
        delivery?.enqueue(signal);
      }
    },
  });
  bridge.setFilters({ wallets: rotation.wallets() });
  async function refreshRoster() {
    const response = await fetch(rosterUrl, { redirect: 'error',
      signal: AbortSignal.any([shutdown.signal, AbortSignal.timeout(4000)]) });
    if (!response.ok) { await response.body?.cancel(); throw Error(`Roster HTTP ${response.status}`); }
    const chunks = [];
    let bytes = 0;
    for await (const chunk of response.body) {
      bytes += chunk.byteLength;
      if (bytes > 70_000) throw Error('Roster response exceeds the byte limit');
      chunks.push(chunk);
    }
    if (stopping) return;
    const data = openWalletRoster(JSON.parse(Buffer.concat(chunks)), rosterKey);
    if (data.at <= lastRosterAt) return;
    rotation.applyPool(parseMonitorWallets(JSON.stringify(data.wallets), { allowEmpty: true }), { initial: lastRosterAt === 0 });
    lastRosterAt = data.at;
    bridge.setFilters({ wallets: rotation.wallets() });
    console.log(JSON.stringify({ event: 'wallet_roster_refresh', ...rotation.health(), at: data.at }));
  }
  function health() {
    const h = bridge.health();
    return { connected: h.connected, ready: h.connected && h.filterClockSeen &&
        Number.isFinite(h.lastMessageAgeMs) && h.lastMessageAgeMs < 5000,
      wallets: rotation.wallets().length, receipts, candidates, gaps: h.gaps, overflow: h.overflow, lastGapAt,
      lastMessageAgeMs: h.lastMessageAgeMs, peakQueue: h.peakQueue, head: h.head,
      roster: { ...rotation.health(), remote: Boolean(rosterUrl), lastRosterAt, rosterFailures },
      delivery: delivery?.health() ?? null };
  }
  const port = process.env.MONITOR_HTTP === '1' ? Number(process.env.PORT ?? 10000) : 0;
  let server;
  if (port) {
    server = createServer((req, res) => {
      if (req.method !== 'GET' || req.url !== '/healthz') { res.writeHead(404).end(); return; }
      const status = health();
      res.writeHead(status.ready ? 200 : 503, { 'content-type': 'application/json' }).end(JSON.stringify(status));
    }).listen(port, '0.0.0.0');
  }
  const timer = setInterval(() => {
    bridge.maintain();
    const now = Date.now();
    rotation.tick(health().ready);
    if (now - lastRotation >= 60_000) {
      lastRotation = now;
      const changed = rotation.rotate();
      if (changed) {
        bridge.setFilters({ wallets: rotation.wallets() });
        console.log(JSON.stringify({ event: 'wallet_roster_rotation', changed, ...rotation.health() }));
      }
    }
    if (rosterUrl && !rosterTask && now >= nextRosterFetch) {
      nextRosterFetch = now + 120_000;
      rosterTask = refreshRoster().catch(() => {
        if (stopping) return;
        rosterFailures++;
        console.warn(JSON.stringify({ event: 'wallet_roster_refresh_failed', failures: rosterFailures }));
      }).finally(() => { rosterTask = null; });
    }
    if (now - lastReport >= 30_000) {
      lastReport = now;
      console.log(JSON.stringify({ event: 'wallet_monitor_health', ...health() }));
    }
  }, 1000);
  bridge.maintain();
  async function stop() {
    if (stopping) return;
    stopping = true;
    clearInterval(timer);
    shutdown.abort();
    bridge.close();
    server?.close();
    await Promise.allSettled([rosterTask, delivery?.close()]);
  }
  process.once('SIGTERM', stop);
  process.once('SIGINT', stop);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) start();
