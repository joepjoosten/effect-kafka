import { Reader, Writer } from "./binary.js"

/** ConsumerProtocolSubscription v0: the topics a member subscribes to. */
export const subscriptionMetadata = (topics: ReadonlyArray<string>): Buffer => {
  const w = new Writer().i16(0).i32(topics.length)
  for (const topic of topics) w.string(topic)
  return w.i32(-1).finish()
}
export const readSubscription = (body: Buffer): ReadonlyArray<string> => {
  const r = new Reader(body)
  const version = r.i16()
  if (version < 0 || version > 3) throw new Error("Unsupported consumer subscription version")
  const topics = r.array(() => r.string())
  r.bytes()
  // Newer subscription versions append owned partitions and rack information.
  return topics
}
/** ConsumerProtocolAssignment v0: the partitions assigned to one member. */
export const assignment = (topics: ReadonlyMap<string, ReadonlyArray<number>>): Buffer => {
  const w = new Writer().i16(0).i32(topics.size)
  for (const [topic, partitions] of topics) {
    w.string(topic).i32(partitions.length)
    for (const p of partitions) w.i32(p)
  }
  return w.i32(-1).finish()
}
export const readAssignment = (body: Buffer): Array<{ topic: string; partition: number }> => {
  const r = new Reader(body)
  if (r.i16() !== 0) throw new Error("Unsupported assignment version")
  const result = r.array(() => {
    const topic = r.string()
    return r.array(() => ({ topic, partition: r.i32() }))
  }).flat()
  r.bytes()
  r.end()
  const keys = result.map((p) => p.topic + ":" + p.partition)
  if (new Set(keys).size !== keys.length || result.some((p) => p.partition < 0)) {
    throw new Error("Invalid partition assignment")
  }
  return result
}

export interface Member {
  readonly id: string
  readonly topics: ReadonlyArray<string>
}
/**
 * Kafka's `range` assignor. For each topic, the subscribed members (ordered by member ID) receive
 * consecutive partition ranges; the first `partitions % members` members receive one extra partition.
 * Every member appears in the result, even with nothing assigned.
 */
export const rangeAssign = (
  members: ReadonlyArray<Member>,
  partitions: ReadonlyMap<string, ReadonlyArray<number>>
): Map<string, Map<string, Array<number>>> => {
  const ordered = [...members].sort((a, b) => a.id < b.id ? -1 : a.id > b.id ? 1 : 0)
  const allocated = new Map(ordered.map((m) => [m.id, new Map<string, Array<number>>()]))
  for (const [topic, ids] of [...partitions].sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)) {
    const eligible = ordered.filter((m) => m.topics.includes(topic))
    let cursor = 0
    for (const [index, member] of eligible.entries()) {
      const count = Math.floor(ids.length / eligible.length) + (index < ids.length % eligible.length ? 1 : 0)
      allocated.get(member.id)!.set(topic, ids.slice(cursor, cursor + count))
      cursor += count
    }
  }
  return allocated
}
