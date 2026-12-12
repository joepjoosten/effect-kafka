import type { DecodedBatch, DecodedRecord } from "./records.js"

export interface AbortedTransaction {
  readonly producerId: bigint
  readonly firstOffset: bigint
}
export interface ReadableInput {
  /** The partition position the Fetch started from. */
  readonly position: bigint
  readonly readCommitted: boolean
  /** Records at or past the last stable offset belong to open transactions. */
  readonly lastStableOffset: bigint
  readonly abortedTransactions: ReadonlyArray<AbortedTransaction>
  /**
   * Producers whose aborted transaction is still open at the end of the previous Fetch of this partition.
   * Updated in place, so pass the same set for every Fetch of a partition.
   */
  readonly activeAborts: Set<bigint>
}
export interface Readable {
  /** Records to deliver, in offset order. */
  readonly records: ReadonlyArray<DecodedRecord>
  /** The position after these batches; never behind the input position. */
  readonly next: bigint
}

/**
 * Selects the records a consumer may deliver from fetched batches. Control batches are never delivered.
 * Under read_committed, aborted transactional data and records past the last stable offset are hidden.
 * Aborted transactions follow the Java client: a producer's data is hidden from the aborted transaction's
 * first offset until that producer's next control batch (its abort marker).
 */
export const readable = (batches: ReadonlyArray<DecodedBatch>, input: ReadableInput): Readable => {
  const pending = [...input.abortedTransactions].sort((a, b) =>
    a.firstOffset < b.firstOffset ? -1 : a.firstOffset > b.firstOffset ? 1 : 0
  )
  const records: Array<DecodedRecord> = []
  let next = input.position
  for (const batch of batches) {
    while (pending.length && pending[0]!.firstOffset <= batch.baseOffset) {
      input.activeAborts.add(pending.shift()!.producerId)
    }
    if (batch.control) input.activeAborts.delete(batch.producerId)
    else if (!(input.readCommitted && batch.transactional && input.activeAborts.has(batch.producerId))) {
      for (const record of batch.records) {
        if (record.offset < next || (input.readCommitted && record.offset >= input.lastStableOffset)) continue
        records.push(record)
      }
    }
    const end = input.readCommitted && batch.nextOffset > input.lastStableOffset
      ? input.lastStableOffset
      : batch.nextOffset
    if (end > next) next = end
  }
  return { records, next }
}
