import { expect, test } from "vitest"
import { readable } from "../src/internal/fetch.js"
import { rangeAssign } from "../src/internal/group.js"
import type { DecodedBatch } from "../src/internal/records.js"

const plain = (assigned: Map<string, Map<string, Array<number>>>) =>
  Object.fromEntries([...assigned].map(([member, topics]) => [member, Object.fromEntries(topics)]))

test("range assignment gives leading members (by ID) the extra partitions, per topic", () => {
  const assigned = rangeAssign(
    [{ id: "c", topics: ["t"] }, { id: "a", topics: ["t"] }, { id: "b", topics: ["t"] }],
    new Map([["t", [0, 1, 2, 3, 4, 5, 6]]])
  )
  expect([...assigned.keys()]).toEqual(["a", "b", "c"])
  expect(plain(assigned)).toEqual({ a: { t: [0, 1, 2] }, b: { t: [3, 4] }, c: { t: [5, 6] } })
})

test("range assignment only splits a topic among its subscribers and keeps idle members", () => {
  const assigned = rangeAssign(
    [{ id: "a", topics: ["x", "y"] }, { id: "b", topics: ["y"] }, { id: "c", topics: ["z"] }],
    new Map([["x", [0, 1]], ["y", [0]]])
  )
  expect(plain(assigned)).toEqual({ a: { x: [0, 1], y: [0] }, b: { y: [] }, c: {} })
})

const record = (offset: bigint) => ({ offset, timestamp: "0", key: null, value: null, headers: {} })
const batch = (
  baseOffset: bigint,
  count: number,
  options: { producerId?: bigint; transactional?: boolean; control?: boolean } = {}
): DecodedBatch => ({
  baseOffset,
  nextOffset: baseOffset + BigInt(count),
  producerId: options.producerId ?? -1n,
  transactional: options.transactional ?? false,
  control: options.control ?? false,
  records: options.control ? [] : Array.from({ length: count }, (_, i) => record(baseOffset + BigInt(i)))
})
const offsets = (result: ReturnType<typeof readable>) => result.records.map((r) => r.offset)

test("readable skips records before the position inside a returned batch", () => {
  const result = readable([batch(0n, 5)], {
    position: 3n,
    readCommitted: false,
    lastStableOffset: 5n,
    abortedTransactions: [],
    activeAborts: new Set()
  })
  expect(offsets(result)).toEqual([3n, 4n])
  expect(result.next).toBe(5n)
})

test("read_committed hides an aborted transaction until its marker, but not other producers", () => {
  const activeAborts = new Set<bigint>()
  const batches = [
    batch(0n, 2, { producerId: 7n, transactional: true }), // aborted
    batch(2n, 1, { producerId: 8n, transactional: true }), // committed elsewhere
    batch(3n, 1, { producerId: 7n, control: true }), // abort marker
    batch(4n, 1, { producerId: 7n, transactional: true }) // a later, committed transaction
  ]
  const input = { position: 0n, lastStableOffset: 5n, abortedTransactions: [{ producerId: 7n, firstOffset: 0n }] }
  expect(offsets(readable(batches, { ...input, readCommitted: true, activeAborts }))).toEqual([2n, 4n])
  expect(activeAborts.size).toBe(0)
  expect(offsets(readable(batches, { ...input, readCommitted: false, activeAborts: new Set() })))
    .toEqual([0n, 1n, 2n, 4n])
})

test("an aborted transaction stays hidden across fetches until its marker arrives", () => {
  const activeAborts = new Set<bigint>()
  const first = readable([batch(0n, 2, { producerId: 7n, transactional: true })], {
    position: 0n,
    readCommitted: true,
    lastStableOffset: 10n,
    abortedTransactions: [{ producerId: 7n, firstOffset: 0n }],
    activeAborts
  })
  expect(offsets(first)).toEqual([])
  const second = readable([batch(2n, 1, { producerId: 7n, transactional: true })], {
    position: first.next,
    readCommitted: true,
    lastStableOffset: 10n,
    abortedTransactions: [],
    activeAborts
  })
  expect(offsets(second)).toEqual([])
  expect(second.next).toBe(3n)
})

test("read_committed stops at the last stable offset and does not advance past it", () => {
  const result = readable([batch(0n, 4)], {
    position: 0n,
    readCommitted: true,
    lastStableOffset: 2n,
    abortedTransactions: [],
    activeAborts: new Set()
  })
  expect(offsets(result)).toEqual([0n, 1n])
  expect(result.next).toBe(2n)
})
