---
"@effect-kafka/native": patch
---

Report broker connection failures during SASL authentication as transport errors instead of "SASL authentication failed", so bootstrap retries, broker failover and consumer recovery apply when SASL is enabled.
