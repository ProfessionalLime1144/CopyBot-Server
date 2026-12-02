import {createRequire} from 'node:module';
import {performance} from 'node:perf_hooks';
import bs58 from 'bs58';
import {GrpcOwnerIdentities, grpcAccountNotification, grpcStatusResult, grpcTransactionResult} from './grpcEventCompatibility.js';

const require = createRequire(import.meta.url);
let subscribeUpdateCodec;
const CLOCK = 'SysvarC1ock11111111111111111111111111111111';
const commitments = {processed: 0, confirmed: 1, finalized: 2};
const unique = (values, length, max) => {
  if (!Array.isArray(values) || values.length > max) throw Error('Subscription capacity');
  return [...new Set(values.map(value => {
    if (typeof value !== 'string' || bs58.decode(value).length !== length) throw Error('Invalid subscription identity');
    return value;
  }))].sort();
};

// Importing this module never opens a connection. Credentials remain pinned to the caller's role.
export function openBoundedGrpc({token, onData, onClose}) {
  if (!/^[a-f0-9]{64}$/i.test(token || '')) throw Error('Assigned gRPC credential required');
  const {credentials, Metadata} = require('@grpc/grpc-js');
  const {GeyserClient, SubscribeRequest} = require('@triton-one/yellowstone-grpc/dist/grpc/geyser.js');
  const client = new GeyserClient('solana-yellowstone-grpc.publicnode.com:443', credentials.createSsl(),
    {'grpc.max_receive_message_length': 1048576, 'grpc.max_send_message_length': 262144});
  const metadata = new Metadata(); metadata.set('x-token', token);
  const stream = client.subscribe(metadata); let closed = false;
  const finish = error => {
    if (closed) return; closed = true; client.close();
    let retryAfterMs = 0;
    try {
      const delay = Number(error?.metadata?.get?.('retry-after')?.[0]) * 1000;
      if (Number.isSafeInteger(delay) && delay > 0) retryAfterMs = delay;
    } catch {}
    onClose(error?.code ?? 'closed', retryAfterMs);
  };
  stream.on('data', onData); stream.on('error', finish); stream.on('end', () => finish());
  return {
    write(request) {
      if (closed) throw Error('gRPC stream closed');
      stream.write(SubscribeRequest.fromPartial(request), error => {if (error) finish(error);});
    },
    close() {if (closed) return; closed = true; stream.cancel(); client.close();},
  };
}

export class GrpcSubscriptionBridge {
  constructor({token, commitment = 'confirmed', open = openBoundedGrpc, now = Date.now,
    onEvent = () => {}, onGap = () => {}, maxQueue = 256, maxQueueBytes = 4194304,
    messageSize, idleMs = 15000, requireBlockTime = false, maxBlockTimeWaitMs = 2000, inPlaceFilters = false,
    drainBudgetMs = 4, workNow = () => performance.now(), successfulWalletOnly = false} = {}) {
    if (!Object.hasOwn(commitments, commitment)) throw Error('Invalid gRPC commitment');
    if (!Number.isInteger(maxQueue) || maxQueue < 1 || maxQueue > 4096 ||
      !Number.isInteger(maxQueueBytes) || maxQueueBytes < 1024 || maxQueueBytes > 16777216 ||
      !Number.isInteger(idleMs) || idleMs < 1000 || !Number.isInteger(maxBlockTimeWaitMs) || maxBlockTimeWaitMs < 1 ||
      maxBlockTimeWaitMs > 10000 || !Number.isFinite(drainBudgetMs) || drainBudgetMs < 1 || drainBudgetMs > 10 ||
      typeof workNow !== 'function' || typeof successfulWalletOnly !== 'boolean') throw Error('Invalid gRPC queue bounds');
    Object.assign(this, {token, commitment, open, now, onEvent, onGap, maxQueue, maxQueueBytes, idleMs,
      requireBlockTime, maxBlockTimeWaitMs, inPlaceFilters, drainBudgetMs, workNow, successfulWalletOnly});
    this.messageSize = messageSize ?? (message => {
      subscribeUpdateCodec ??= require('@triton-one/yellowstone-grpc/dist/grpc/geyser.js').SubscribeUpdate;
      // The writer already has the exact encoded size; counting needs no output buffer.
      return subscribeUpdateCodec.encode(message).len;
    });
    this.filters = {accounts: [], wallets: [], signatures: []};
    this.queue = []; this.queueBytes = 0; this.seen = new Map(); this.times = new Map();
    this.waitingTimes = []; this.waitingBytes = 0; this.waitingSignatures = new Set();
    this.owners = new GrpcOwnerIdentities(); this.generation = 0; this.revision = 0;
    this.connection = null; this.closed = false; this.ready = false; this.draining = false;
    this.acceptedLabels = new Set(); this.filterDirty = false; this.awaitingFilterAck = false; this.filterAt = 0;
    this.retryAt = 0; this.failures = 0; this.lastAt = 0; this.head = null; this.headAt = 0;
    this.clockAt = 0; this.clockSlot = 0; this.openedAt = 0;
    this.stats = {connections: 0, messages: 0, delivered: 0, duplicates: 0, gaps: 0,
      overflow: 0, malformed: 0, staleCallbacks: 0, peakQueue: 0, peakBytes: 0, callbackErrors: 0,
      timestampsJoined: 0, maxTimestampWaitMs: 0, drainYields: 0, slotStatuses: {}};
  }
  setFilters({accounts = [], wallets = [], signatures = []} = {}) {
    if (this.closed) throw Error('gRPC bridge closed');
    const next = {accounts: unique(accounts, 32, 1024), wallets: unique(wallets, 32, 100),
      signatures: unique(signatures, 64, 256)};
    if (JSON.stringify(next) === JSON.stringify(this.filters)) return false;
    this.filters = next; this.revision++;
    if (this.connection && this.inPlaceFilters && Object.values(next).some(a => a.length)) {
      if (!this.awaitingFilterAck) this.filterAt = this.now();
      this.filterDirty = true; this.ready = false;
    } else if (this.connection) this.disconnect('filter_change', false);
    if (!Object.values(next).some(a => a.length)) {this.seen.clear(); this.owners.clear();}
    return true;
  }
  request() {
    const label = this.label;
    const status = Object.fromEntries(this.filters.signatures.map((signature, i) =>
      [`${label}_s${i}`, {signature, vote: false}]));
    const walletSuccess = this.successfulWalletOnly ? {failed: false} : {};
    if (this.filters.wallets.length) status[`${label}_wallet_status`] = {accountInclude: this.filters.wallets, vote: false, ...walletSuccess};
    return {accounts: {[label]: {account: [...new Set([...this.filters.accounts, CLOCK])]}},
      slots: {[label]: {filterByCommitment: true}}, blocksMeta: this.filters.wallets.length ? {[label]: {}} : {},
      transactions: this.filters.wallets.length ? {[label]: {accountInclude: this.filters.wallets, vote: false, ...walletSuccess}} : {},
      transactionsStatus: status, commitment: commitments[this.commitment],
      blocks: {}, entry: {}, accountsDataSlice: []};
  }
  maintain() {
    if (this.closed || !Object.values(this.filters).some(a => a.length)) return;
    if (this.waitingTimes.length && this.now() - this.waitingTimes[0].at >= this.maxBlockTimeWaitMs) this.disconnect('block_time_missing');
    if (this.connection && this.now() - this.lastAt > this.idleMs) this.disconnect('stream_idle');
    if (this.connection && this.now() - (this.headAt || this.openedAt) > this.idleMs) this.disconnect('head_stalled');
    if (this.connection && this.ready && this.now() - this.clockAt > this.idleMs) this.disconnect('account_lane_stalled');
    if (this.connection && !this.ready && this.now() - this.filterAt > this.idleMs) this.disconnect('filter_unready');
    if (this.connection && this.filterDirty && !this.awaitingFilterAck) {
      const oldLabel = this.label;
      this.label = `bridge_${this.generation}_${this.revision}`;
      this.acceptedLabels = new Set([oldLabel, this.label]);
      this.filterDirty = false; this.awaitingFilterAck = true; this.filterAt = this.now();
      try {this.connection.write(this.request());} catch {this.disconnect('filter_write');}
    }
    if (this.connection || this.now() < this.retryAt) return;
    const generation = ++this.generation;
    this.label = `bridge_${generation}_${this.revision}`; this.lastAt = this.now(); this.openedAt = this.now(); this.ready = false;
    this.acceptedLabels = new Set([this.label]); this.filterDirty = false; this.awaitingFilterAck = true; this.filterAt = this.now();
    this.stats.connections++;
    try {
      const connection = this.open({token: this.token,
        onData: message => this.receive(message, generation),
        onClose: (code,retryAfterMs) => {if (generation === this.generation) this.disconnect(code === 8 ? 'rate_limit' : 'stream_closed',true,
          {grpcStatusCode:Number.isInteger(code)&&code>=0&&code<=16?code:null,retryAfterMs});}});
      // An injected or immediately failing transport can close during open().
      if (generation !== this.generation || this.closed) {connection.close(); return;}
      this.connection = connection; connection.write(this.request());
    } catch {if (generation === this.generation) this.disconnect('stream_open');}
  }
  disconnect(reason, backoff = true, detail = {}) {
    if (this.closed) return;
    const accountClockSlot = this.clockSlot;
    this.generation++; this.connection?.close(); this.connection = null;
    this.ready = false; this.head = null; this.headAt = 0; this.clockAt = 0; this.clockSlot = 0;
    this.queue = []; this.queueBytes = 0; this.times.clear();
    this.waitingTimes = []; this.waitingBytes = 0; this.waitingSignatures.clear();
    this.acceptedLabels.clear(); this.filterDirty = false; this.awaitingFilterAck = false;
    this.stats.gaps++;
    const delay = backoff ? Math.min(60000, 1000 * 2 ** Math.min(this.failures++, 6)) : 0;
    const retryAfterMs=Number.isSafeInteger(detail.retryAfterMs)&&detail.retryAfterMs>0
      &&Number.isSafeInteger(this.now()+detail.retryAfterMs)?detail.retryAfterMs:0;
    this.retryAt = this.now() + Math.max(reason === 'rate_limit' ? Math.max(60000, delay) : delay,retryAfterMs);
    // A gap requires account snapshots/history/status reconciliation, never a guessed failure.
    try {Promise.resolve(this.onGap({reason, retryAt: this.retryAt, commitment: this.commitment, accountClockSlot,
          ...(Number.isInteger(detail.grpcStatusCode)?{grpcStatusCode:detail.grpcStatusCode}:{}),
          ...(retryAfterMs?{retryAfterMs}:{})}))
      .catch(() => {this.stats.callbackErrors++;});}
    catch {this.stats.callbackErrors++;}
  }
  receive(message, generation = this.generation) {
    if (this.closed || generation !== this.generation) {this.stats.staleCallbacks++; return;}
    this.lastAt = this.now(); this.stats.messages++;
    if (message.ping) {try {this.connection?.write({ping: {id: 1}});} catch {this.disconnect('ping_write');} return;}
    const labels = message.filters ?? [];
    if (!labels.some(label => [...this.acceptedLabels].some(active => label === active || label.startsWith(`${active}_`)))) return;
    let size;
    try {size = this.messageSize(message);} catch {this.stats.malformed++; this.disconnect('message_decode'); return;}
    if (!Number.isSafeInteger(size) || size < 1 || size > 1048576) {this.disconnect('message_size'); return;}
    if (this.queue.length + this.waitingTimes.length >= this.maxQueue || this.queueBytes + this.waitingBytes + size > this.maxQueueBytes) {
      this.stats.overflow++; this.disconnect('queue_overflow'); return;
    }
    this.queue.push({message, size, generation, at: this.now()}); this.queueBytes += size;
    this.recordPeak();
    if (!this.draining) {this.draining = true; queueMicrotask(() => this.drain());}
  }
  async drain() {
    try {
      let batch = 0, batchAt = this.workNow();
      const pauseIfBusy = () => {
        if (++batch < 32 && this.workNow() - batchAt < this.drainBudgetMs) return null;
        this.stats.drainYields++;
        return new Promise(resolve => setImmediate(() => {batch = 0; batchAt = this.workNow(); resolve();}));
      };
      while (this.queue.length && !this.closed) {
        const item = this.queue.shift(); this.queueBytes -= item.size;
        if (item.generation !== this.generation) continue;
        let event;
        try {event = this.convert(item.message);} catch {this.stats.malformed++; this.disconnect('event_decode'); continue;}
        if (event?.kind === 'transaction' && this.requireBlockTime &&
          (event.result.blockTime == null || this.waitingTimes.length)) {
          // Keep transaction order while awaiting the same slot's indexed timestamp.
          if (this.queueBytes + this.waitingBytes + item.size * 2 > this.maxQueueBytes) {
            this.stats.overflow++; this.disconnect('timestamp_queue_overflow'); continue;
          }
          this.waitingTimes.push({...item, message: undefined, event}); this.waitingSignatures.add(this.eventKey(event));
          this.waitingBytes += item.size * 2; this.recordPeak();
        } else if (event) this.deliver(event, item);
        while (this.waitingTimes.length && this.times.has(this.waitingTimes[0].event.slot)) {
          const waiting = this.waitingTimes.shift(); this.waitingBytes -= waiting.size * 2;
          this.waitingSignatures.delete(this.eventKey(waiting.event));
          if (waiting.generation !== this.generation) continue;
          waiting.event.result.blockTime = this.times.get(waiting.event.slot);
          const waitMs = this.now() - waiting.at; this.stats.timestampsJoined++;
          this.stats.maxTimestampWaitMs = Math.max(this.stats.maxTimestampWaitMs, waitMs);
          this.deliver({...waiting.event, timestampWaitMs: waitMs}, waiting);
          const pause = pauseIfBusy(); if (pause) await pause;
        }
        const pause = pauseIfBusy(); if (pause) await pause;
      }
    } finally {this.draining = false;}
  }
  recordPeak() {
    this.stats.peakQueue = Math.max(this.stats.peakQueue, this.queue.length + this.waitingTimes.length);
    this.stats.peakBytes = Math.max(this.stats.peakBytes, this.queueBytes + this.waitingBytes);
  }
  eventKey(event) {return `${event.kind}:${event.signature}:${event.slot}`;}
  deliver(event, item) {
    if (this.closed || item.generation !== this.generation) return;
    try {
      // Dispatch into the consumer's existing bounded work queue, never await a swap/RPC here.
      const returned = this.onEvent({...event, receivedAt: item.at, wireBytes: item.size,
        commitment: this.commitment, generation: item.generation});
      if (returned && typeof returned.then === 'function') {
        Promise.resolve(returned).catch(() => {});
        throw Error('gRPC onEvent must be a synchronous dispatcher');
      }
      if (this.closed || item.generation !== this.generation) return;
      if (event.kind === 'transaction' || event.kind === 'status') {
        this.seen.set(this.eventKey(event), this.now());
        if (this.seen.size > 2000) this.seen.delete(this.seen.keys().next().value);
      }
      this.stats.delivered++;
    }
    catch {this.stats.callbackErrors++; this.disconnect('consumer_failure');}
  }
  convert(message) {
    if (message.account) {
      const row = message.account, event = grpcAccountNotification(row, this.label, this.owners);
      if (event.address === CLOCK) {
        this.clockAt = this.now();
        this.clockSlot = Math.max(this.clockSlot, event.params.result.context.slot);
        if (message.filters?.includes(this.label)) {
          this.awaitingFilterAck = false; this.ready = !this.filterDirty; this.acceptedLabels = new Set([this.label]);
        }
        return null;
      }
      if (!this.filters.accounts.includes(event.address)) return null;
      // Preserve slot/writeVersion, including forks; the coherent-price assembler decides admissibility.
      return {kind: 'account', ...event, isStartup: !!row.isStartup};
    }
    if (message.slot) {
      const slot = Number(message.slot.slot);
      if (!Number.isSafeInteger(slot) || slot < 0) throw Error('Invalid head slot');
      const status = message.slot.status;
      if ([0, 1, 2, 3, 4, 5, 6].includes(status)) this.stats.slotStatuses[status] = (this.stats.slotStatuses[status] || 0) + 1;
      // Finalized notifications can follow newer processed/confirmed slots.
      // They are lifecycle events, not permission to rewind or refresh the live head.
      if ([0, 1, 2].includes(status) && (this.head == null || slot > this.head)) {this.head = slot; this.headAt = this.now();}
      if (this.ready && this.now() - this.openedAt >= this.idleMs) this.failures = 0;
      return {kind: 'slot', ...message.slot, slot};
    }
    if (message.blockMeta) {
      const slot = Number(message.blockMeta.slot), time = Number(message.blockMeta.blockTime?.timestamp);
      if (Number.isSafeInteger(slot) && Number.isSafeInteger(time) && time >= 0 && message.blockMeta.blockTime) {
        this.times.set(slot, time); if (this.times.size > 128) this.times.delete(this.times.keys().next().value);
      }
      return null;
    }
    let event;
    if (message.transaction) event = {kind: 'transaction', ...grpcTransactionResult(message.transaction,
      {blockTime: this.times.get(Number(message.transaction.slot)) ?? null})};
    else if (message.transactionStatus) event = {kind: 'status', ...grpcStatusResult(message.transactionStatus, this.commitment)};
    else return null;
    const key = this.eventKey(event);
    if (this.seen.has(key) || this.waitingSignatures.has(key)) {this.stats.duplicates++; return null;}
    return event;
  }
  health() {
    return {...this.stats, slotStatuses: {...this.stats.slotStatuses}, connected: !!this.connection, filterClockSeen: this.ready,
      // A clock proves subscription activity, not initialized/coherent pool prices.
      coherentPricesReady: false, head: this.head, lastMessageAgeMs: this.stats.messages ? this.now() - this.lastAt : null,
      accountClockAgeMs: this.clockAt ? this.now() - this.clockAt : null,
      accountClockSlot: this.clockSlot, headAgeMs: this.headAt ? this.now() - this.headAt : null,
      queued: this.queue.length, queuedBytes: this.queueBytes, seen: this.seen.size,
      waitingTimestamps: this.waitingTimes.length, waitingTimestampBytes: this.waitingBytes,
      filterRevisionPending: this.filterDirty || this.awaitingFilterAck,
      ownerIdentities: this.owners.values.size, blockTimes: this.times.size, retryAt: this.retryAt};
  }
  close() {
    if (this.closed) return; this.closed = true; this.generation++; this.connection?.close();
    this.connection = null; this.ready = false; this.head = null; this.headAt = 0; this.clockAt = 0; this.clockSlot = 0;
    this.queue = []; this.queueBytes = 0;
    this.waitingTimes = []; this.waitingBytes = 0; this.waitingSignatures.clear();
    this.acceptedLabels.clear();
    this.seen.clear(); this.times.clear(); this.owners.clear(); this.filters = {accounts: [], wallets: [], signatures: []};
  }
}
