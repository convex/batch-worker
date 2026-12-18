---
"@convex-dev/batch-worker": patch
---

Allow decreasing debounceMs and having the loop live-restart. Also fixes a bug
where kicking after a long debounceMs delay coudl lead to excessive idle
looping. (#49)
