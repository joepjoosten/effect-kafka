---
"@effect-kafka/native": minor
---

Add the consumer option `offsetOutOfRange: "fail" | "reset"`. The default, `"fail"`, keeps today's behaviour: a position outside the partition's log (for example, a committed offset that retention deleted) stops the consumer with OFFSET_OUT_OF_RANGE. `"reset"` moves to the earliest offset when the subscription sets `fromBeginning`, and to the latest offset otherwise.

Consumers now back off from 250 ms up to 10 seconds between rejoin attempts instead of retrying every 250 ms.

Producers, consumers and transactions cache each broker's supported API versions, so a steady-state send opens two sockets (Metadata and Produce) instead of four.
