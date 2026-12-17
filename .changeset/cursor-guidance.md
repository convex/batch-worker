---
"@convex-dev/batch-worker": patch
---

- Docs: a cursor is only needed when the work query pages through data that
  stays in place. Queues whose worker deletes or claims what it processes can
  read from the front each time. The examples drop their cursors accordingly.
