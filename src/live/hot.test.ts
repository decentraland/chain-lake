import { test } from 'node:test'
import assert from 'node:assert/strict'
import { DatasetConfig } from '../config'
import { Registry } from '../discover'
import { RpcCall, RpcClient } from '../follow/rpc'
import { parseQuery } from '../serve/query'
import { HotChain } from './hot'

const STATIC = '0x' + '5a'.repeat(20)
const FACTORY = '0x' + 'fa'.repeat(20)
const CREATED = '0x' + 'c0'.repeat(20)
const PROXY_CREATED = '0x' + 'cf'.repeat(32)
const EVENT = '0x' + '01'.repeat(32)
const hex = (n: number) => '0x' + n.toString(16)

const hash = (fork: string, n: number) => '0x' + fork + String(n).padStart(63, '0')

interface FakeBlock {
  hash: string
  parentHash: string
  logs: { address: string; topics: string[] }[]
}

/** A chain the test can extend and reorganize, behind an RpcClient. */
class FakeChain {
  blocks = new Map<number, FakeBlock>()
  latest = 0

  extend(to: number, fork = 'a', logs: Record<number, FakeBlock['logs']> = {}) {
    for (let n = this.latest + 1; n <= to; n++) this.set(n, fork, logs[n] ?? [])
    this.latest = to
  }

  /** Replaces every block from `from` on with a fork. */
  reorg(from: number, fork: string, logs: Record<number, FakeBlock['logs']> = {}) {
    for (let n = from; n <= this.latest; n++) this.set(n, fork, logs[n] ?? [])
  }

  private set(n: number, fork: string, logs: FakeBlock['logs']) {
    this.blocks.set(n, { hash: hash(fork, n), parentHash: this.blocks.get(n - 1)?.hash ?? '0xgenesis', logs })
  }

  client(): RpcClient {
    const answer = (c: RpcCall): unknown => {
      if (c.method === 'eth_getBlockByNumber') {
        const n = c.params[0] === 'latest' ? this.latest : parseInt(c.params[0] as string, 16)
        const b = this.blocks.get(n)!
        return { number: hex(n), hash: b.hash, parentHash: b.parentHash, timestamp: hex(n) }
      }
      if (c.method === 'eth_getLogs') {
        const f = c.params[0] as { address: string[]; topics?: string[][]; fromBlock: string; toBlock: string }
        const out: unknown[] = []
        for (let n = parseInt(f.fromBlock, 16); n <= parseInt(f.toBlock, 16); n++) {
          this.blocks.get(n)!.logs.forEach((l, i) => {
            if (!f.address.includes(l.address) || (f.topics && !f.topics[0].includes(l.topics[0]))) return
            out.push({ logIndex: hex(i), transactionIndex: hex(i), transactionHash: `0xtx${n}-${i}`, blockHash: this.blocks.get(n)!.hash, blockNumber: hex(n), address: l.address, data: '0x', topics: l.topics })
          })
        }
        return out
      }
      if (c.method === 'eth_getTransactionByHash') {
        const [n, i] = (c.params[0] as string).slice(4).split('-').map(Number)
        return { hash: c.params[0], from: '0xf', to: null, input: '0x', transactionIndex: hex(i), blockNumber: hex(n), blockHash: this.blocks.get(n)!.hash }
      }
      throw new Error(`unexpected ${c.method}`)
    }
    return {
      call: async (method: string, params: unknown[]) => answer({ method, params }),
      batch: async (calls: RpcCall[]) => calls.map(answer),
    } as unknown as RpcClient
  }
}

const config: DatasetConfig = {
  dataset: 'ethereum-mainnet',
  chainId: 1,
  fromBlock: 0,
  contracts: [{ name: 'Static', address: STATIC }],
  factories: [{ name: 'Factory', address: FACTORY, fromBlock: 0, topic0: PROXY_CREATED, addressTopic: 1 }],
}

function setup(chain: FakeChain, baseHeight: number, maxBlocks = 100) {
  const registry: Registry = { dataset: config.dataset, height: baseHeight, contracts: [] }
  const base = { height: baseHeight, hash: chain.blocks.get(baseHeight)!.hash }
  const hot = new HotChain(chain.client(), config, registry, () => base, { addressesPerCall: 10, maxBlocks })
  return { hot, base }
}

const query = parseQuery({ type: 'evm', fromBlock: 0, fields: { log: { address: true } }, logs: [{}] })

test('hot blocks run from the finalized base to the chain head', async () => {
  const chain = new FakeChain()
  chain.extend(20, 'a', { 18: [{ address: STATIC, topics: [EVENT] }] })
  const { hot } = setup(chain, 15)
  await hot.poll()

  assert.deepEqual(hot.head(), { number: 20, hash: hash('a', 20) })
  assert.equal(hot.size, 5)
  const page = hot.page(query, 16, 20)!
  assert.deepEqual(page.logs.map((l) => l.block_number), [18])
  assert.equal(page.upper.number, 20)
})

test('hot blocks finalized while a request waited are left to the finalized blocks', async () => {
  const chain = new FakeChain()
  chain.extend(20, 'a', { 18: [{ address: STATIC, topics: [EVENT] }] })
  const { hot, base } = setup(chain, 15)
  await hot.poll()

  // The follower finalizes up to block 19 before the next poll trims the hot blocks.
  Object.assign(base, { height: 19, hash: hash('a', 19) })
  assert.equal(hot.page(query, 16, 20), undefined, 'block 16 is no longer hot')
  assert.deepEqual(hot.page(query, 20, 20)!.upper.number, 20)

  // Nor is the head ever reported below the base.
  chain.extend(22)
  Object.assign(base, { height: 21, hash: hash('a', 21) })
  assert.deepEqual(hot.head(), { number: 21, hash: hash('a', 21) })
})

test('a reorg rebuilds the hot blocks from the base, with the new fork', async () => {
  const chain = new FakeChain()
  chain.extend(20, 'a', { 18: [{ address: STATIC, topics: [EVENT] }] })
  const { hot } = setup(chain, 15)
  await hot.poll()

  chain.reorg(17, 'b', { 19: [{ address: STATIC, topics: [EVENT] }] })
  chain.extend(22, 'b')
  await hot.poll()

  assert.deepEqual(hot.head(), { number: 22, hash: hash('b', 22) })
  assert.equal(hot.hashOf(18), hash('b', 18))
  assert.deepEqual(hot.page(query, 16, 22)!.logs.map((l) => l.block_number), [19])
})

test('a contract created in a hot block keeps being followed in later polls', async () => {
  const chain = new FakeChain()
  chain.extend(20, 'a', { 17: [{ address: FACTORY, topics: [PROXY_CREATED, '0x' + '0'.repeat(24) + CREATED.slice(2)] }] })
  const { hot } = setup(chain, 15)
  await hot.poll()

  chain.extend(23, 'a', { 22: [{ address: CREATED, topics: [EVENT] }] })
  await hot.poll()
  assert.deepEqual(hot.page(query, 16, 23)!.logs.map((l) => `${l.block_number}:${l.address.slice(0, 4)}`), ['17:0xfa', '22:0xc0'])
})

test('hot blocks are not served while the follower is far behind the head', async () => {
  const chain = new FakeChain()
  chain.extend(500)
  const { hot } = setup(chain, 100, 50)
  await hot.poll()
  assert.equal(hot.size, 0)
  assert.deepEqual(hot.head(), { number: 100, hash: hash('a', 100) })
})

test('a contract created in a hot block has its logs from that same block', async () => {
  const chain = new FakeChain()
  chain.extend(20, 'a', {
    17: [
      { address: FACTORY, topics: [PROXY_CREATED, '0x' + '0'.repeat(24) + CREATED.slice(2)] },
      { address: CREATED, topics: [EVENT] },
    ],
  })
  const { hot } = setup(chain, 15)
  await hot.poll()
  assert.deepEqual(hot.page(query, 16, 20)!.logs.map((l) => `${l.block_number}:${l.address.slice(0, 4)}`), ['17:0xfa', '17:0xc0'])
})

test('a reorg that does not make the chain longer is still noticed', async () => {
  const chain = new FakeChain()
  chain.extend(20, 'a')
  const { hot } = setup(chain, 15)
  await hot.poll()
  assert.deepEqual(hot.head(), { number: 20, hash: hash('a', 20) })

  // The head is replaced at the same height.
  chain.reorg(20, 'b')
  await hot.poll()
  assert.deepEqual(hot.head(), { number: 20, hash: hash('b', 20) })

  // And then by a shorter branch.
  chain.reorg(19, 'c')
  chain.latest = 19
  await hot.poll()
  assert.deepEqual(hot.head(), { number: 19, hash: hash('c', 19) })
})

test('hot blocks never answer for heights the follower has finalized', async () => {
  const chain = new FakeChain()
  chain.extend(20, 'a')
  const { hot, base } = setup(chain, 15)
  await hot.poll()
  Object.assign(base, { height: 18, hash: hash('a', 18) })
  assert.equal(hot.hashOf(17), undefined)
  assert.equal(hot.hashOf(18), undefined)
  assert.equal(hot.hashOf(19), hash('a', 19))
})

test('hot blocks that no longer hang from the finalized base are not served until the next poll', async () => {
  const chain = new FakeChain()
  chain.extend(20, 'a', { 18: [{ address: STATIC, topics: [EVENT] }] })
  const { hot, base } = setup(chain, 15)
  await hot.poll()

  // The follower finalizes block 16 of another branch before the next hot poll.
  chain.reorg(16, 'b')
  Object.assign(base, { height: 16, hash: hash('b', 16) })
  assert.deepEqual(hot.head(), { number: 16, hash: hash('b', 16) }, 'no hot head from the branch that lost')
  assert.equal(hot.hashOf(17), undefined)
  assert.equal(hot.page(query, 17, 20), undefined, 'a client continuing from B16 never gets A17-A20')
  assert.equal(hot.size, 0)

  await hot.poll()
  assert.deepEqual(hot.head(), { number: 20, hash: hash('b', 20) })
  assert.equal(hot.page(query, 17, 20)!.upper.hash, hash('b', 20))
})

test('a fork answer takes the hashes the fork check holds, not a node behind them', async () => {
  const chain = new FakeChain()
  chain.extend(20, 'a')
  const { hot } = setup(chain, 15)
  chain.reorg(17, 'b')
  await hot.poll()
  assert.equal(hot.hashOf(19), hash('b', 19))

  // The node that answers next is still on the branch that lost.
  chain.reorg(17, 'a')
  const blocks = await hot.previousBlocks(19, (n) => hot.hashOf(n), 10)
  assert.deepEqual(
    blocks.map((b) => b.hash),
    [hash('a', 10), hash('a', 11), hash('a', 12), hash('a', 13), hash('a', 14), hash('a', 15), hash('a', 16), hash('b', 17), hash('b', 18), hash('b', 19)]
  )
})

test('a kept fork answer is not reused once the fork check holds another hash', async () => {
  const chain = new FakeChain()
  chain.extend(20, 'a')
  const { hot } = setup(chain, 15)
  await hot.poll()
  const known = (n: number) => hot.hashOf(n)
  assert.equal((await hot.previousBlocks(19, known, 5)).at(-1)!.hash, hash('a', 19))

  // Within the answer's few seconds, a poll rebuilds the hot blocks on another branch.
  chain.reorg(18, 'b')
  await hot.poll()
  assert.deepEqual(
    (await hot.previousBlocks(19, known, 5)).map((b) => b.hash),
    [hash('a', 15), hash('a', 16), hash('a', 17), hash('b', 18), hash('b', 19)]
  )
})

test('a kept fork answer that still agrees is reused without asking the node', async () => {
  const chain = new FakeChain()
  chain.extend(20, 'a')
  const { hot } = setup(chain, 15)
  await hot.poll()
  const known = (n: number) => hot.hashOf(n)
  const first = await hot.previousBlocks(19, known, 5)
  // The node changes below the base, which the fork check does not hold; the kept answer stands.
  chain.reorg(15, 'z')
  assert.equal(await hot.previousBlocks(19, known, 5), first)
})

test('a kept fork answer is not reused once the fork check no longer holds the refused block', async () => {
  const chain = new FakeChain()
  chain.extend(20, 'a')
  const { hot, base } = setup(chain, 15)
  await hot.poll()
  const known = (n: number) => hot.hashOf(n)
  assert.equal((await hot.previousBlocks(19, known, 5)).at(-1)!.hash, hash('a', 19))

  // Block 19 is finalized on another branch and leaves what the fork check holds; it now asks the node.
  chain.reorg(18, 'b')
  Object.assign(base, { height: 19, hash: hash('b', 19) })
  assert.equal(known(19), undefined)
  assert.equal((await hot.previousBlocks(19, known, 5)).at(-1)!.hash, hash('b', 19))
})
