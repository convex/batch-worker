---
"@convex-dev/batch-worker": minor
---

Add an optional `runBy` deadline to `ping`. A sleeping worker that's already due
to wake by then is left alone, and an earlier deadline gets a small alarm
instead of waking the loop now, so pings for future work don't waste loop runs
or conflict with each other.
