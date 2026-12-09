---
"@convex-dev/batch-worker": patch
---

Keep the monitor watching a worker that sleeps on an idle `timeoutMs` (#41).

- A query or mutation that throws at wake-up is restarted after `monitorLagMs`
  instead of leaving the worker dead with status `idle` until the next ping.
- A `ping` that lands just before the wake-up no longer leaves the worker marked
  `running` with no monitor, where a throwing run could only be recovered with
  `kick`.
- When a `ping` wakes a sleeping worker early, the monitor is brought forward to
  match.
