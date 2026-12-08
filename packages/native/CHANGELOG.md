# @effect-kafka/native

## 0.6.3

### Patch Changes

- d7c8cc9: Build and test against effect 4.2.1 (and `@effect/vitest` 4.2.1). Docs now target `effect@4.2.1`. The `effect` peer range is unchanged (`^4.0.0`).
- Updated dependencies [d7c8cc9]
  - @effect-kafka/core@0.6.3

## 0.6.2

### Patch Changes

- 92fa6d7: Internal: lint with oxlint, format with dprint and type check with `@effect/tsgo`, matching the Effect repository's tooling. Behaviour and public types are unchanged.
- Updated dependencies [92fa6d7]
  - @effect-kafka/core@0.6.2

## 0.6.1

### Patch Changes

- 279f27f: Build and test against `effect@4.1.4`. The `effect` peer range is still `^4.0.0`.
- Updated dependencies [279f27f]
  - @effect-kafka/core@0.6.1

## 0.6.0

### Minor Changes

- 54e015a: Upgrade to the stable Effect 4.0.0 release. The `effect` peer dependency is now `^4.0.0` instead of the pinned `4.0.0-rc.112`.

### Patch Changes

- Updated dependencies [54e015a]
  - @effect-kafka/core@0.6.0

## 0.5.0

### Minor Changes

- 3be3f79: Add Effect spans for native sends, metadata discovery, authentication and Produce acknowledgement validation. Document KafkaJS migration semantics and provide reproducible TLS/SASL latency, throughput and emitted-bundle comparisons.

### Patch Changes

- @effect-kafka/core@0.5.0

## 0.4.0

### Minor Changes

- ccc1686: Expose local SASLprep through `SaslPrep.prepare`, `SaslPrep.prepareUnsafe`, and the
  `@effect-kafka/native/SaslPrep` subpath. Use the same implementation for SCRAM and
  remove `@mongodb-js/saslprep` and its transitive dependencies. Include reproducible
  Unicode 3.2 tables and credential-free typed errors. Correct empty mapped strings
  and reject the previously omitted U+FFFFE/U+FFFFF noncharacters.

### Patch Changes

- @effect-kafka/core@0.4.0

## 0.3.0

### Minor Changes

- 53d7441: Add native classic consumer groups, SASL PLAIN and SCRAM authentication, gzip and
  Zstandard compression, and scoped Kafka transactions with fenced consumer offset
  commits. Expose optional consumer group metadata in the shared record contract.
  Native requires Node 22.15+ and remains independent of KafkaJS and librdkafka.

### Patch Changes

- Updated dependencies [53d7441]
  - @effect-kafka/core@0.3.0

## 0.2.0

### Minor Changes

- 0e9b464: Add a native Effect Kafka producer with TCP/TLS transport, broker discovery, keyed partitioning, and uncompressed record batches. No Kafka client library is required.

### Patch Changes

- @effect-kafka/core@0.2.0
