import bs58 from 'bs58';
import {unsignedRaw, transactionAccountKeys} from './transactionBalances.js';

const integer = (value, name) => {
  try {
    const raw = unsignedRaw(value);
    if (raw > BigInt(Number.MAX_SAFE_INTEGER)) throw Error();
    return Number(raw);
  } catch {throw Error(`Invalid ${name}`);}
};
export function grpcPublicKey(value) {
  const bytes = Buffer.from(value ?? []);
  if (bytes.length !== 32) throw Error('Invalid gRPC public key');
  return bs58.encode(bytes);
}
export function grpcSignature(value) {
  const bytes = Buffer.from(value ?? []);
  if (bytes.length !== 64) throw Error('Invalid gRPC signature');
  return bs58.encode(bytes);
}

export class GrpcOwnerIdentities {
  constructor(limit = 32) {
    if (!Number.isInteger(limit) || limit < 1 || limit > 128) throw Error('Invalid owner identity limit');
    this.limit = limit; this.values = new Map();
  }
  get(bytes) {
    if (bytes?.length !== 32) throw Error('Invalid owner identity');
    const key = Buffer.from(bytes).toString('base64');
    if (this.values.has(key)) return this.values.get(key);
    const value = grpcPublicKey(bytes);
    if (this.values.size < this.limit) this.values.set(key, value);
    return value;
  }
  clear() { this.values.clear(); }
}

export function grpcAccountNotification(row, subscription, owners = new GrpcOwnerIdentities(), maxBytes = 65536) {
  const info = row?.account;
  if (!info || info.data?.length > maxBytes) throw Error('Missing or oversized gRPC account');
  const raw = Buffer.from(info.data ?? []), slot = integer(row.slot, 'account slot');
  const lamports = unsignedRaw(info.lamports), rentEpoch = unsignedRaw(info.rentEpoch);
  if (lamports > BigInt(Number.MAX_SAFE_INTEGER)) throw Error('Unsafe account lamports');
  const version = unsignedRaw(info.writeVersion);
  return {address: grpcPublicKey(info.pubkey), writeVersion: version, raw,
    params: {subscription, result: {context: {slot}, value: {owner: owners.get(info.owner),
      data: [raw.toString('base64'), 'base64'], lamports: Number(lamports), executable: !!info.executable,
      // Preserve uint64 rent epochs instead of rounding the u64::MAX sentinel.
      rentEpoch: rentEpoch <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(rentEpoch) : String(rentEpoch), space: raw.length}}}};
}

function rawFailure(error) {
  if (error == null) return null;
  const bytes = Buffer.from(error.err ?? []);
  if (!bytes.length) throw Error('Missing gRPC failure bytes');
  // Yellowstone carries bincode, not JSON-RPC's decoded TransactionError enum.
  return {source: 'grpc', rawBase64: bytes.toString('base64'), requiresRpcErrorDetails: true};
}
function tokenBalances(rows = []) {
  return rows.map(row => {
    const decimals = integer(row.uiTokenAmount?.decimals, 'token decimals');
    if (decimals > 255) throw Error('Invalid token decimals');
    const amount = String(unsignedRaw(row.uiTokenAmount?.amount));
    return {...row, accountIndex: integer(row.accountIndex, 'token account index'),
      owner: row.owner || undefined, programId: row.programId || undefined,
      uiTokenAmount: {...row.uiTokenAmount, amount, decimals}};
  });
}
function instruction(row) {
  return {programIdIndex: integer(row.programIdIndex, 'program index'),
    accounts: Array.from(row.accounts ?? [], i => integer(i, 'instruction account index')),
    data: bs58.encode(Buffer.from(row.data ?? [])), ...(row.stackHeight == null ? {} : {stackHeight: integer(row.stackHeight, 'stack height')})};
}

export function grpcTransactionResult(row, {blockTime = null} = {}) {
  const info = row?.transaction, tx = info?.transaction, message = tx?.message, meta = info?.meta;
  if (!message || !meta || !tx.signatures?.length) throw Error('Incomplete gRPC transaction');
  const signatures = tx.signatures.map(grpcSignature), signature = grpcSignature(info.signature);
  if (signatures[0] !== signature) throw Error('gRPC signature mismatch');
  const slot = integer(row.slot, 'transaction slot');
  const result = {slot, blockTime: blockTime == null ? null : integer(blockTime, 'block time'),
    transaction: {signatures, message: {header: {...message.header},
      accountKeys: (message.accountKeys ?? []).map(grpcPublicKey),
      recentBlockhash: grpcPublicKey(message.recentBlockhash),
      instructions: (message.instructions ?? []).map(instruction),
      ...(message.addressTableLookups?.length ? {addressTableLookups: message.addressTableLookups.map(x => ({
        accountKey: grpcPublicKey(x.accountKey), writableIndexes: Array.from(x.writableIndexes), readonlyIndexes: Array.from(x.readonlyIndexes)}))} : {})}},
    meta: {err: rawFailure(meta.err), fee: String(unsignedRaw(meta.fee)),
      preBalances: (meta.preBalances ?? []).map(x => String(unsignedRaw(x))),
      postBalances: (meta.postBalances ?? []).map(x => String(unsignedRaw(x))),
      preTokenBalances: tokenBalances(meta.preTokenBalances), postTokenBalances: tokenBalances(meta.postTokenBalances),
      loadedAddresses: {writable: (meta.loadedWritableAddresses ?? []).map(grpcPublicKey),
        readonly: (meta.loadedReadonlyAddresses ?? []).map(grpcPublicKey)},
      logMessages: meta.logMessagesNone ? null : [...(meta.logMessages ?? [])],
      innerInstructions: meta.innerInstructionsNone ? null : (meta.innerInstructions ?? []).map(x => ({
        index: integer(x.index, 'inner instruction index'), instructions: (x.instructions ?? []).map(instruction)})),
      ...(meta.computeUnitsConsumed == null ? {} : {computeUnitsConsumed: String(unsignedRaw(meta.computeUnitsConsumed))})}};
  if (result.meta.preBalances.length !== result.meta.postBalances.length) throw Error('Mismatched native balance vectors');
  const keys = transactionAccountKeys(result);
  if (keys.length !== result.meta.preBalances.length) throw Error('Account keys do not match native balances');
  for (const balance of [...result.meta.preTokenBalances, ...result.meta.postTokenBalances]) {
    if (balance.accountIndex >= keys.length) throw Error('Token balance account index outside transaction');
  }
  for (const ix of [...result.transaction.message.instructions,
    ...(result.meta.innerInstructions ?? []).flatMap(row => row.instructions)]) {
    if (ix.programIdIndex >= keys.length || ix.accounts.some(index => index >= keys.length)) throw Error('Instruction account index outside transaction');
  }
  if (meta.returnData && !meta.returnDataNone) result.meta.returnData = {
    programId: grpcPublicKey(meta.returnData.programId), data: [Buffer.from(meta.returnData.data).toString('base64'), 'base64']};
  return {signature, slot, result, failed: result.meta.err !== null,
    // The installed proto exposes only a versioned boolean, not the wire version.
    wireVersionKnown: !message.versioned, ...(message.versioned ? {} : {wireVersion: 'legacy'})};
}

export function grpcStatusResult(row, commitment) {
  if (!['processed', 'confirmed', 'finalized'].includes(commitment)) throw Error('Invalid subscription commitment');
  return {signature: grpcSignature(row.signature), slot: integer(row.slot, 'status slot'),
    commitment, err: rawFailure(row.err)};
}

export class GrpcSignatureEvidence {
  constructor({now = Date.now, maxPending = 256, ttlMs = 120000} = {}) {
    if (typeof now !== 'function' || !Number.isInteger(maxPending) || maxPending < 1 || maxPending > 4096 ||
      !Number.isSafeInteger(ttlMs) || ttlMs < 1) throw Error('Invalid signature evidence bounds');
    Object.assign(this, {now, maxPending, ttlMs}); this.pending = new Map();
  }
  watch(signature, commitment = 'confirmed') {
    if (!['processed', 'confirmed', 'finalized'].includes(commitment)) throw Error('Invalid confirmation commitment');
    if (bs58.decode(signature).length !== 64) throw Error('Invalid confirmation signature');
    const prior = this.pending.get(signature);
    if (prior) {
      if (prior.commitment !== commitment) throw Error('Signature commitment already registered');
      return prior;
    }
    if (!this.pending.has(signature) && this.pending.size >= this.maxPending) throw Error('Pending signature capacity');
    const row = {signature, commitment, state: 'pending', at: this.now(), evidence: null};
    this.pending.set(signature, row); return row;
  }
  observe(evidence) {
    const pending = this.pending.get(evidence.signature);
    const rank = {processed: 0, confirmed: 1, finalized: 2};
    if (!pending || !Object.hasOwn(rank, evidence.commitment)) return false;
    integer(evidence.slot, 'confirmation slot');
    if (rank[evidence.commitment] < rank[pending.commitment]) return false;
    if (['succeeded', 'failed'].includes(pending.state)) return false;
    pending.state = evidence.err ? 'failed' : 'succeeded'; pending.evidence = evidence; return true;
  }
  expire() {
    for (const row of this.pending.values()) if (row.state === 'pending' && this.now() - row.at >= this.ttlMs) {
      row.state = 'reconcile_required';
    }
  }
  disconnect() {
    for (const row of this.pending.values()) if (row.state === 'pending') row.state = 'reconcile_required';
  }
  remove(signature) { this.pending.delete(signature); }
  clear() { this.pending.clear(); }
}
