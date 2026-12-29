---
"@convex-dev/batch-worker": patch
---

The monitor no longer cancels its own scheduled job. On convex 1.50 and later
that threw `ScheduledFunctionCancelingItself` and rolled back the restart of a
dead or stuck loop. (#53)
