import {
  Consumer,
  type ConsumerGroupMetadata,
  type ConsumerRecord,
  KafkaError,
  type Subscription
} from "@effect-kafka/core"
import { Cause, Effect, Exit, Layer } from "effect"
import { brokerError, checked, type Client, type ClientOptions, integer, makeClient } from "./internal/client.js"
import { readable } from "./internal/fetch.js"
import { assignment, rangeAssign, readAssignment, readSubscription, subscriptionMetadata } from "./internal/group.js"
import { ErrorCode, isRetriableLookupError, isTopicName, KafkaBrokerError } from "./internal/protocol.js"
import { decodeBatches } from "./internal/records.js"
import type { Endpoint } from "./internal/transport.js"

export interface ConsumerOptions extends ClientOptions {
  readonly groupId: string
  readonly sessionTimeoutMs?: number
  readonly heartbeatIntervalMs?: number
  readonly rebalanceTimeoutMs?: number
  readonly fetchWaitMs?: number
  readonly autoCommit?: boolean
  readonly isolationLevel?: "read_committed" | "read_uncommitted"
  /**
   * What to do when a partition's position is no longer in its log, for example after retention deleted
   * the committed offset. `"fail"` (the default) stops the consumer with the broker's OFFSET_OUT_OF_RANGE
   * error. `"reset"` moves to the earliest offset when the subscription sets `fromBeginning`, and to the
   * latest offset otherwise; records between the old position and the new one are skipped.
   */
  readonly offsetOutOfRange?: "fail" | "reset"
}

const EARLIEST_TIMESTAMP = -2n
const LATEST_TIMESTAMP = -1n
const RETRY_INITIAL_MS = 250
const RETRY_MAX_MS = 10_000

/** Failures after which the member rejoins the group instead of stopping. */
const isRejoinError = (code: number): boolean =>
  isRetriableLookupError(code) ||
  code === ErrorCode.IllegalGeneration ||
  code === ErrorCode.UnknownMemberId ||
  code === ErrorCode.RebalanceInProgress

interface Settings {
  readonly groupId: string
  readonly session: number
  readonly heartbeat: number
  readonly rebalance: number
  readonly wait: number
  readonly readCommitted: boolean
  readonly autoCommit: boolean
  readonly resetOutOfRange: boolean
}

const makeSettings = (options: ConsumerOptions, requestTimeoutMs: number): Settings => {
  if (!options.groupId || Buffer.byteLength(options.groupId) > 32767) throw new Error("Invalid groupId")
  const session = integer(options.sessionTimeoutMs ?? 30000, "sessionTimeoutMs", 1000, 2147483647)
  const isolation = options.isolationLevel ?? "read_committed"
  if (isolation !== "read_committed" && isolation !== "read_uncommitted") throw new Error("Invalid isolationLevel")
  const outOfRange = options.offsetOutOfRange ?? "fail"
  if (outOfRange !== "fail" && outOfRange !== "reset") throw new Error("Invalid offsetOutOfRange")
  return {
    groupId: options.groupId,
    session,
    heartbeat: integer(options.heartbeatIntervalMs ?? 3000, "heartbeatIntervalMs", 1, session - 1),
    rebalance: integer(options.rebalanceTimeoutMs ?? 60000, "rebalanceTimeoutMs", session, 2147483647),
    wait: integer(options.fetchWaitMs ?? 500, "fetchWaitMs", 0, requestTimeoutMs - 1),
    readCommitted: isolation === "read_committed",
    autoCommit: options.autoCommit !== false,
    resetOutOfRange: outOfRange === "reset"
  }
}

export const consumerLayer = (options: ConsumerOptions): Layer.Layer<Consumer, KafkaError> =>
  Layer.effect(
    Consumer,
    Effect.gen(function*() {
      const client = yield* makeClient({
        ...options,
        requestTimeoutMs: options.requestTimeoutMs ?? Math.max(35000, (options.rebalanceTimeoutMs ?? 60000) + 5000)
      })
      const settings = yield* checked(
        "native.consumer.config",
        () => makeSettings(options, client.config.transport.requestTimeoutMs)
      )
      return Consumer.of({ consume: (subscription, handler) => consume(client, settings, subscription, handler) })
    })
  )

/** Mutable membership of one `consume` call, kept across rejoins. */
interface Membership {
  memberId: string
  coordinator: Endpoint | undefined
  /** The generation whose records may still be processed and committed. */
  current: ConsumerGroupMetadata | undefined
  /** A handler failure ends consumption; it is never retried by rejoining. */
  handlerFailed: boolean
}

const consume = <E, R>(
  client: Client,
  settings: Settings,
  subscription: Subscription,
  handler: (record: ConsumerRecord) => Effect.Effect<void, E, R>
): Effect.Effect<never, KafkaError | E, R> =>
  Effect.scoped(Effect.gen(function*() {
    const topics = yield* checked("native.consumer.subscribe", () => {
      if (!subscription.topics.length || !subscription.topics.every(isTopicName)) {
        throw new Error("Native subscriptions require explicit topic names")
      }
      integer(subscription.partitionsConsumedConcurrently ?? 1, "partitionsConsumedConcurrently", 1, 1024)
      return [...new Set(subscription.topics as ReadonlyArray<string>)].sort()
    })
    const membership: Membership = { memberId: "", coordinator: undefined, current: undefined, handlerFailed: false }
    yield* Effect.addFinalizer(() =>
      Effect.suspend(() => {
        membership.current = undefined
        return membership.coordinator && membership.memberId
          ? client.rpc(membership.coordinator, "LeaveGroup", {
            groupId: settings.groupId,
            memberId: membership.memberId
          }).pipe(Effect.ignore)
          : Effect.void
      })
    )
    let delay = RETRY_INITIAL_MS
    const generation = Effect.gen(function*() {
      const { coordinator, group, partitions } = yield* joinGroup(client, settings, topics, membership)
      delay = RETRY_INITIAL_MS
      const session = memberSession(client, coordinator, group, membership)
      const poll = makePoller(client, settings, subscription, coordinator, group, session, membership, handler)
      const process = Effect.forever(
        Effect.forEach(partitions, poll, {
          concurrency: subscription.partitionsConsumedConcurrently ?? 1,
          discard: true
        }).pipe(Effect.andThen(Effect.sleep(partitions.length ? 10 : settings.heartbeat)))
      )
      return yield* Effect.raceFirst(
        process,
        Effect.forever(Effect.sleep(settings.heartbeat).pipe(Effect.andThen(session.heartbeat)))
      ).pipe(Effect.ensuring(Effect.sync(() => {
        membership.current = undefined
      })))
    })
    // Rejoin after coordinator, leader, transport and rebalance failures, backing off up to RETRY_MAX_MS.
    const run = (): Effect.Effect<never, KafkaError | E, R> =>
      generation.pipe(Effect.catchTag("KafkaError", (error) => {
        if (membership.handlerFailed || !(error instanceof KafkaError)) return Effect.fail(error)
        const code = error.cause instanceof KafkaBrokerError ? error.cause.code : undefined
        const recoverable = code === undefined
          ? error.operation === "native.connect" || error.operation === "native.request"
          : isRejoinError(code)
        if (!recoverable) return Effect.fail(error)
        if (code === ErrorCode.IllegalGeneration || code === ErrorCode.UnknownMemberId) membership.memberId = ""
        membership.current = undefined
        const wait = delay
        delay = Math.min(delay * 2, RETRY_MAX_MS)
        return Effect.sleep(wait).pipe(Effect.andThen(Effect.suspend(run)))
      }))
    return yield* run()
  }))

/** Finds the coordinator, joins the group, assigns partitions when leader, and syncs the assignment. */
const joinGroup = (client: Client, settings: Settings, topics: ReadonlyArray<string>, membership: Membership) =>
  Effect.gen(function*() {
    const coordinator = yield* client.coordinator(settings.groupId, 0)
    membership.coordinator = coordinator
    const join = () =>
      client.rpc(coordinator, "JoinGroup", {
        groupId: settings.groupId,
        memberId: membership.memberId,
        groupInstanceId: null,
        sessionTimeoutMs: settings.session,
        rebalanceTimeoutMs: settings.rebalance,
        protocolType: "consumer",
        protocols: [{ name: "range", metadata: subscriptionMetadata(topics) }]
      })
    let joined = yield* join()
    if (joined.errorCode === ErrorCode.MemberIdRequired) {
      membership.memberId = joined.memberId
      joined = yield* join()
    }
    yield* checked("native.consumer.join", () => brokerError("JoinGroup", joined.errorCode))
    membership.memberId = joined.memberId
    const group: ConsumerGroupMetadata = {
      groupId: settings.groupId,
      generationId: joined.generationId,
      memberId: joined.memberId,
      groupInstanceId: null
    }
    const assignments: Array<{ memberId: string; assignment: Buffer }> = []
    if (joined.leader === joined.memberId) {
      const members = yield* checked(
        "native.consumer.assignment",
        () => joined.members.map((m) => ({ id: m.memberId, topics: readSubscription(m.metadata) }))
      )
      const partitions = new Map<string, ReadonlyArray<number>>()
      for (const topic of new Set(members.flatMap((m) => m.topics))) {
        partitions.set(topic, (yield* client.discover(topic)).partitions.map((p) => p.id))
      }
      for (const [memberId, topics] of rangeAssign(members, partitions)) {
        assignments.push({ memberId, assignment: assignment(topics) })
      }
    }
    const synced = yield* client.rpc(coordinator, "SyncGroup", { ...group, groupInstanceId: null, assignments })
    const partitions = yield* checked("native.consumer.assignment", () => {
      const result = readAssignment(synced.assignment)
      if (result.some((p) => !topics.includes(p.topic))) throw new Error("Assignment contains unsubscribed topic")
      return result
    })
    membership.current = group
    return { coordinator, group, partitions }
  })

/** Heartbeat and commit for one generation; both fail once the generation has ended. */
const memberSession = (
  client: Client,
  coordinator: Endpoint,
  group: ConsumerGroupMetadata,
  membership: Membership
) => {
  const alive = checked("native.consumer.generation", () => {
    if (membership.current !== group) {
      throw new KafkaBrokerError({ api: "ConsumerGeneration", code: ErrorCode.IllegalGeneration })
    }
  })
  const heartbeat = Effect.gen(function*() {
    yield* alive
    yield* client.rpc(coordinator, "Heartbeat", { ...group, groupInstanceId: null })
  })
  const commit = (topic: string, partition: number, offset: bigint) =>
    Effect.gen(function*() {
      yield* alive
      const response = yield* client.rpc(coordinator, "OffsetCommit", {
        groupId: group.groupId,
        generationIdOrMemberEpoch: group.generationId,
        memberId: group.memberId,
        retentionTimeMs: -1n,
        topics: [{
          name: topic,
          partitions: [{ partitionIndex: partition, committedOffset: offset, committedMetadata: null }]
        }]
      })
      yield* checked("native.consumer.commit", () => {
        const result = response.topics[0]
        const written = result?.partitions[0]
        if (
          response.topics.length !== 1 || result!.name !== topic || result!.partitions.length !== 1 ||
          written!.partitionIndex !== partition
        ) throw new Error("Invalid OffsetCommit response")
        brokerError("OffsetCommit", written!.errorCode)
      })
    })
  return { alive, heartbeat, commit }
}
type MemberSession = ReturnType<typeof memberSession>

/** Builds the per-partition fetch step for one generation. Positions live only as long as the generation. */
const makePoller = <E, R>(
  client: Client,
  settings: Settings,
  subscription: Subscription,
  coordinator: Endpoint,
  group: ConsumerGroupMetadata,
  session: MemberSession,
  membership: Membership,
  handler: (record: ConsumerRecord) => Effect.Effect<void, E, R>
) => {
  const positions = new Map<string, bigint>()
  const aborted = new Map<string, Set<bigint>>()
  const isolationLevel = settings.readCommitted ? 1 : 0
  const maxBytes = client.config.transport.maxResponseBytes - 1024

  // A position for a partition without a usable one: earliest with fromBeginning, otherwise latest.
  const reset = (leader: Endpoint, topic: string, partition: number) =>
    Effect.gen(function*() {
      const result = yield* client.rpc(leader, "ListOffsets", {
        replicaId: -1,
        isolationLevel,
        topics: [{
          name: topic,
          partitions: [{
            partitionIndex: partition,
            timestamp: subscription.fromBeginning ? EARLIEST_TIMESTAMP : LATEST_TIMESTAMP
          }]
        }]
      })
      return yield* checked("native.consumer.offset", () => {
        const p = result.topics.find((t) => t.name === topic)?.partitions.find((p) => p.partitionIndex === partition)
        if (!p) throw new Error("Missing initial offset")
        brokerError("ListOffsets", p.errorCode)
        if (p.offset < 0n) throw new Error("Invalid initial offset")
        return p.offset
      })
    })

  // The group's committed offset, or the reset position when the group has none for this partition.
  const committed = (leader: Endpoint, topic: string, partition: number) =>
    Effect.gen(function*() {
      const response = yield* client.rpc(coordinator, "OffsetFetch", {
        groupId: settings.groupId,
        topics: [{ name: topic, partitionIndexes: [partition] }]
      })
      const offset = yield* checked("native.consumer.offset", () => {
        const p = response.topics.find((t) => t.name === topic)?.partitions.find((p) => p.partitionIndex === partition)
        if (!p) throw new Error("Missing committed offset")
        brokerError("OffsetFetch", p.errorCode)
        return p.committedOffset
      })
      return offset < 0n ? yield* reset(leader, topic, partition) : offset
    })

  return ({ topic, partition }: { topic: string; partition: number }) =>
    Effect.gen(function*() {
      const key = topic + ":" + partition
      const metadata = yield* client.discover(topic)
      const leaderId = metadata.partitions.find((p) => p.id === partition)?.leader
      const leader = leaderId === undefined ? undefined : metadata.brokers.get(leaderId)
      if (!leader) {
        return yield* new KafkaError({
          operation: "native.consumer.metadata",
          cause: new KafkaBrokerError({ api: "Metadata", code: ErrorCode.NotLeaderOrFollower })
        })
      }
      const position = positions.get(key) ?? (yield* committed(leader, topic, partition))
      positions.set(key, position)
      const fetched = yield* client.rpc(leader, "Fetch", {
        replicaId: -1,
        maxWaitMs: settings.wait,
        minBytes: 1,
        maxBytes,
        isolationLevel,
        sessionId: 0,
        sessionEpoch: -1,
        forgottenTopicsData: [],
        rackId: "",
        topics: [{
          topic,
          partitions: [{
            partition,
            currentLeaderEpoch: -1,
            fetchOffset: position,
            logStartOffset: -1n,
            partitionMaxBytes: maxBytes
          }]
        }]
      })
      const response = yield* checked("native.consumer.fetch", () => {
        const p = fetched.responses.find((t) => t.topic === topic)?.partitions.find((p) =>
          p.partitionIndex === partition
        )
        if (!p) throw new Error("Missing Fetch partition")
        if (!(settings.resetOutOfRange && p.errorCode === ErrorCode.OffsetOutOfRange)) {
          brokerError("Fetch", p.errorCode)
        }
        return p
      })
      if (response.errorCode === ErrorCode.OffsetOutOfRange) {
        positions.set(key, yield* reset(leader, topic, partition))
        return
      }
      const batches = yield* checked(
        "native.consumer.decode",
        () => decodeBatches(response.records ?? Buffer.alloc(0), client.config.transport.maxResponseBytes)
      )
      const activeAborts = aborted.get(key) ?? new Set<bigint>()
      aborted.set(key, activeAborts)
      const { next, records } = readable(batches, {
        position,
        readCommitted: settings.readCommitted,
        lastStableOffset: response.lastStableOffset,
        abortedTransactions: response.abortedTransactions ?? [],
        activeAborts
      })
      for (const record of records) {
        yield* session.alive
        const exit = yield* Effect.suspend(() =>
          handler({
            topic,
            partition,
            offset: record.offset.toString(),
            timestamp: record.timestamp,
            key: record.key,
            value: record.value,
            headers: record.headers,
            groupMetadata: group,
            heartbeat: session.heartbeat,
            commit: session.commit(topic, partition, record.offset + 1n)
          })
        ).pipe(Effect.exit)
        if (Exit.isFailure(exit)) {
          if (!Cause.hasInterrupts(exit.cause)) membership.handlerFailed = true
          return yield* Effect.failCause(exit.cause)
        }
        if (settings.autoCommit) yield* session.commit(topic, partition, record.offset + 1n)
      }
      positions.set(key, next)
    })
}
