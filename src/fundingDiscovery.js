import bs58 from 'bs58';

export const USDC = 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v';
const system = Buffer.alloc(32);
const token = Buffer.from(bs58.decode('TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA'));
const wsol = Buffer.from(bs58.decode('So11111111111111111111111111111111111111112'));

export function fundingAccountKeys(info) {
  return [...info.transaction.message.accountKeys, ...info.meta.loadedWritableAddresses, ...info.meta.loadedReadonlyAddresses];
}

export function scanFunding(info, keys, { minUsd, solUsd, minFollowUsd = minUsd }, onTransfer) {
  const { meta, transaction: { message } } = info;
  const minSolRaw = BigInt(Math.ceil(minFollowUsd / solUsd * 1e9));
  const minUsdcRaw = BigInt(Math.ceil(minFollowUsd * 1e6));
  const fundingSolRaw = BigInt(Math.ceil(minUsd / solUsd * 1e9));
  const fundingUsdcRaw = BigInt(Math.ceil(minUsd * 1e6));
  let wrappedAccounts;
  function read(ix) {
    const program = keys[ix.programIdIndex], data = ix.data, accounts = ix.accounts;
    if (!program || !data?.length || !accounts?.length) return;
    if (program.equals(system)) {
      if (data.length < 12) return;
      const opcode = data.readUInt32LE(0);
      if (opcode !== 2 && opcode !== 11) return;
      const raw = data.readBigUInt64LE(4);
      if (raw < minSolRaw) return;
      const source = accounts[0], transferredTo = accounts[opcode === 11 ? 2 : 1];
      wrappedAccounts ??= transferTokenAccounts(message, meta, keys);
      const wrapped = wrappedAccounts.get(transferredTo);
      const dest = wrapped ? wrapped.closeTo : transferredTo;
      if (source === dest || !keys[source] || !keys[dest]) return;
      const before = BigInt(meta.preBalances[dest]), after = BigInt(meta.postBalances[dest]);
      if (wrapped && after - before < raw) return;
      onTransfer({ wallet: bs58.encode(keys[dest]), walletKey: keys[dest].toString('hex'), funder: bs58.encode(keys[source]),
        viaWrappedSol: Boolean(wrapped), sourceDrained: String(meta.postBalances[source]) === '0',
        currency: 'SOL', amountRaw: raw.toString(), usd: Number(raw) / 1e9 * solUsd,
        qualifies: raw >= fundingSolRaw, hasPriorBalance: before > 0n });
      return;
    }
    if (!program.equals(token) || data.length < 9 || (data[0] !== 3 && data[0] !== 12)) return;
    const raw = data.readBigUInt64LE(1);
    if (raw < minUsdcRaw) return;
    const source = accounts[0], dest = accounts[data[0] === 12 ? 2 : 1];
    const credited = meta.postTokenBalances.find(row => row.accountIndex === dest && row.mint === USDC);
    if (!credited?.owner) return;
    const debited = meta.preTokenBalances.find(row => row.accountIndex === source && row.mint === USDC);
    if (!debited?.owner || credited.owner === debited.owner) return;
    const previous = meta.preTokenBalances.find(row => row.accountIndex === dest);
    onTransfer({ wallet: credited.owner, walletKey: Buffer.from(bs58.decode(credited.owner)).toString('hex'),
      funder: debited.owner, currency: 'USDC', amountRaw: raw.toString(), usd: Number(raw) / 1e6,
      qualifies: raw >= fundingUsdcRaw,
      hasPriorBalance: previous?.uiTokenAmount?.amount != null && previous.uiTokenAmount.amount !== '0' });
  }
  // Inner instructions run before the next outer instruction, so a chain can advance inside one receipt.
  const inner = new Map(meta.innerInstructions.map(row => [row.index, row.instructions]));
  for (const [index, ix] of message.instructions.entries()) {
    read(ix);
    for (const child of inner.get(index) ?? []) read(child);
  }
}

function transferTokenAccounts(message, meta, keys) {
  const accounts = new Map();
  for (const row of [...meta.preTokenBalances, ...meta.postTokenBalances]) accounts.set(row.accountIndex, {});
  const wsolAccounts = new Set(), split = new Set(), closes = [];
  function inspect(ix) {
    const program = keys[ix.programIdIndex], data = ix.data;
    if (!program || !data?.length || !ix.accounts?.length) return;
    const [first, second] = ix.accounts;
    if (program.equals(system) && data.length >= 52) {
      const kind = data.readUInt32LE(0);
      if ((kind === 0 || kind === 3) && !data.subarray(-32).equals(system)) accounts.set(second, {});
    }
    if (!program.equals(token)) return;
    if ([1, 16, 18].includes(data[0])) {
      accounts.set(first, {});
      if (keys[second]?.equals(wsol)) wsolAccounts.add(first);
    }
    if (data[0] === 3 || data[0] === 12) split.add(first);
    if (data[0] === 9) closes.push([first, second]);
  }
  for (const ix of message.instructions) inspect(ix);
  for (const row of meta.innerInstructions) for (const ix of row.instructions) inspect(ix);
  for (const [account, dest] of closes) {
    if (wsolAccounts.has(account) && !split.has(account) && String(meta.preBalances[account]) === '0' &&
        String(meta.postBalances[account]) === '0' && !accounts.has(dest)) accounts.set(account, { closeTo: dest });
  }
  return accounts;
}

export function fundingActions(logs = []) {
  const result = { buy: false, sell: false, swap: false, liquidity: false };
  for (const line of logs) {
    const action = /^Program log: Instruction: (\w+)/.exec(line)?.[1];
    if (!action) continue;
    if (/^Buy(?:V\d+|Exact|$)/i.test(action)) result.buy = true;
    if (/^Sell(?:V\d+|Exact|$)/i.test(action)) result.sell = true;
    if (/^(Swap|Route|SharedAccountsRoute|Trade)/i.test(action)) result.swap = true;
    if (/^(Migration|Migrate|InitializePool|CreatePool|AddLiquidity|RemoveLiquidity|Deposit|Withdraw)/i.test(action)) result.liquidity = true;
  }
  return result;
}

export function fundingSignalGroup(buys, minimum, windowMs) {
  const includesWindow = (rows, field) => {
    const times = rows.map(row => row[field]);
    return Math.max(...times) - Math.min(...times) <= windowMs;
  };
  const funders = new Map();
  for (const buy of buys) {
    const same = funders.get(buy.funder) ?? [];
    same.push(buy);
    funders.set(buy.funder, same);
  }
  const shared = [...funders.values()].filter(group => group.length >= minimum && includesWindow(group, 'at'))
    .sort((a, b) => b.length - a.length)[0];
  if (shared) return { link: 'shared_funder', members: shared };
  const ordered = [...buys].sort((a, b) => a.fundedAt - b.fundedAt);
  const timed = ordered.map((_, i) => ordered.slice(i).filter(row => row.fundedAt - ordered[i].fundedAt <= windowMs))
    .filter(group => group.length >= minimum && includesWindow(group, 'at'))
    .sort((a, b) => b.length - a.length)[0];
  return timed ? { link: 'funded_within_window', members: timed } : null;
}
