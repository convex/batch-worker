---
"@convex-dev/batch-worker": patch
---

- A `ping` without `config` keeps the stored config instead of resetting it.
- A negative delay (`debounceMs`, `timeoutMs`, `pollIntervalMs`) counts as 0
  instead of making the scheduler throw on every attempt.
