import bs58 from 'bs58';

export function unsignedRaw(value) {
  if (typeof value === 'number' && (!Number.isSafeInteger(value) || value < 0)) throw new Error('Unsafe raw integer');
  if (!['string', 'number', 'bigint'].includes(typeof value) || !/^\d{1,20}$/.test(String(value))) throw new Error('Invalid raw integer');
  const raw = BigInt(value);
  if (raw > 18446744073709551615n) throw new Error('Raw integer exceeds uint64');
  return raw;
}

function pubkey(value) {
  if (typeof value === 'string') return value;
  if (value?.pubkey) return pubkey(value.pubkey);
  if (typeof value?.toBase58 === 'function') return value.toBase58();
  if (Buffer.isBuffer(value) || value instanceof Uint8Array || Array.isArray(value)) return bs58.encode(Buffer.from(value));
  throw new Error('Invalid account key');
}

export function transactionAccountKeys(tx) {
  const message = tx?.transaction?.message ?? tx?.message ?? {};
  const meta = tx?.meta ?? {};
  if (typeof message.getAccountKeys === 'function') {
    const keys = message.getAccountKeys({ accountKeysFromLookups: meta.loadedAddresses });
    return Array.from({ length: keys.length }, (_, index) => pubkey(keys.get(index)));
  }
  const raw = message.accountKeys ?? message.staticAccountKeys ?? [];
  const keys = raw.map(pubkey);
  // jsonParsed already expands lookup-table keys into accountKeys.
  if (raw.some(key => key?.source === 'lookupTable')) return keys;
  return [...keys,
    ...(meta.loadedWritableAddresses ?? meta.loadedAddresses?.writable ?? []).map(pubkey),
    ...(meta.loadedReadonlyAddresses ?? meta.loadedAddresses?.readonly ?? []).map(pubkey)];
}

export function nativeLamportDelta(meta, walletIndex, includeFee = true) {
  if (walletIndex < 0 || !meta || meta.err) return null;
  const delta = unsignedRaw(meta.postBalances?.[walletIndex]) - unsignedRaw(meta.preBalances?.[walletIndex])
    + (includeFee && walletIndex === 0 ? unsignedRaw(meta.fee ?? 0) : 0n);
  if (delta > BigInt(Number.MAX_SAFE_INTEGER) || delta < -BigInt(Number.MAX_SAFE_INTEGER)) throw new Error('Unsafe native delta');
  return Number(delta);
}

export function ownedTokenChanges(meta, walletAddress) {
  if (!walletAddress || !meta || meta.err) return [];
  const pre = meta.preTokenBalances ?? [], post = meta.postTokenBalances ?? [];
  const bucket = new Map();
  const add = (balances, opposite, sign) => {
    const seen = new Set();
    const others = new Map(opposite.map(entry => [`${entry.accountIndex}:${entry.mint}`, entry]));
    for (const balance of balances) {
      const key = `${balance.accountIndex}:${balance.mint}`;
      if (seen.has(key)) throw new Error('Duplicate token balance');
      seen.add(key);
      const other = others.get(key);
      const owner = balance.owner ?? other?.owner;
      if (owner !== walletAddress) continue;
      const raw = unsignedRaw(balance.uiTokenAmount?.amount);
      const decimals = balance.uiTokenAmount?.decimals;
      if (!Number.isInteger(decimals) || decimals < 0 || decimals > 255) throw new Error('Invalid token decimals');
      const current = bucket.get(balance.mint) ?? { mint: balance.mint, deltaRaw: 0n, preRaw: 0n, decimals };
      if (current.decimals !== decimals) throw new Error('Conflicting token decimals');
      current.deltaRaw += sign * raw;
      if (sign < 0n) current.preRaw += raw;
      bucket.set(balance.mint, current);
    }
  };
  add(pre, post, -1n);
  add(post, pre, 1n);
  return [...bucket.values()].filter(change => change.deltaRaw !== 0n)
    .map(change => ({ ...change, delta: Number(change.deltaRaw) }));
}

export function walletTradeSolDelta(meta, walletIndex, walletAddress) {
  if (!meta || meta.err) return null;
  let total = BigInt(nativeLamportDelta(meta, walletIndex) ?? 0);
  const pre = meta.preTokenBalances ?? [], post = meta.postTokenBalances ?? [];
  const before = new Map(pre.map(balance => [balance.accountIndex, balance]));
  const after = new Map(post.map(balance => [balance.accountIndex, balance]));
  // Account lamports include WSOL and rent. Summing owned accounts cancels
  // wrap/unwrap and ATA rent movements, while retaining real SOL tips/spend.
  for (const index of new Set([...before.keys(), ...after.keys()])) {
    if (index === walletIndex) continue;
    const a = before.get(index), b = after.get(index);
    const preOwner = a?.owner ?? (a?.mint === b?.mint ? b?.owner : null);
    const postOwner = b?.owner ?? (a?.mint === b?.mint ? a?.owner : null);
    if (preOwner === walletAddress) total -= unsignedRaw(meta.preBalances?.[index]);
    if (postOwner === walletAddress) total += unsignedRaw(meta.postBalances?.[index]);
  }
  if (total > BigInt(Number.MAX_SAFE_INTEGER) || total < -BigInt(Number.MAX_SAFE_INTEGER)) throw new Error('Unsafe SOL portfolio delta');
  return Number(total);
}

export function receiptSolReceived(tx, walletAddress = null) {
  try {
    if (!tx?.meta || tx.meta.err) return null;
    const keys = transactionAccountKeys(tx);
    const index = walletAddress ? keys.indexOf(String(walletAddress)) : 0;
    if (index < 0) return null;
    const delta = walletTradeSolDelta(tx.meta, index, walletAddress ? String(walletAddress) : keys[0]);
    return delta == null ? null : delta / 1e9;
  } catch { return null; }
}

export function receiptTokenDecrease(tx, walletAddress, mint) {
  try {
    if (!walletAddress || !tx?.meta || tx.meta.err) return { observed: false, soldRaw: 0n };
    const relevant = [...(tx.meta.preTokenBalances ?? []), ...(tx.meta.postTokenBalances ?? [])]
      .some(balance => balance.mint === mint && balance.owner === walletAddress);
    if (!relevant) return { observed: false, soldRaw: 0n };
    const change = ownedTokenChanges(tx.meta, walletAddress).find(entry => entry.mint === mint);
    return { observed: true, soldRaw: change?.deltaRaw < 0n ? -change.deltaRaw : 0n };
  } catch { return { observed: false, soldRaw: 0n }; }
}
