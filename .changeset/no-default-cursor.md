---
"@convex-dev/batch-worker": minor
---

- Breaking: `defineBatchWorkerValidators` no longer defaults the cursor to a
  commit timestamp. Without a `cursor` validator, the work query's args are just
  `{ name }` and neither the query nor the mutation can return a cursor. Workers
  that paginate with a commit-timestamp cursor should pass
  `cursor: v.commitTs()`.
- `vDefaultCursor` and `DefaultCursor` are deprecated.
