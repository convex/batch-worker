import { v, type Value } from "convex/values";
import type { FunctionHandle } from "convex/server";
import { internalMutation } from "./functions.js";
import {
  alarm as alarmHelper,
  continueRunning,
  getWorker,
  getOrCreateWorkerState,
  goIdle,
  scheduleWaiting,
} from "./kick.js";
import {
  nonNegative,
  RUNNING_THRESHOLD_MS,
  type BatchQueryArgs,
  type BatchResult,
  type WorkerResult,
} from "./shared.js";

const DEFAULT_POLL_INTERVAL_MS = 200;
const DEFAULT_COOLDOWN_MS = 2000;

/**
 * The worker's main loop. At most one is scheduled/running per worker, enforced
 * by the `generation` check: a stale scheduled loop (superseded by a newer
 * (re)start or the monitor) exits silently.
 *
 * Each iteration runs the work query as a *snapshot* read (no OCC dependency),
 * runs the worker mutation if there's a batch, then reschedules itself:
 *  - more work / no result hint → run again immediately,
 *  - mutation returned debounce/timeout → wait (interruptible) accordingly,
 *  - query reported idle with a timeout → sleep until then,
 *  - query idle within cooldown → poll,
 *  - cooldown elapsed → confirm with a real (dependency) read, then go idle.
 */
export const loop = internalMutation({
  args: { name: v.string(), generation: v.int64() },
  handler: async (ctx, { name, generation }) => {
    const worker = await getWorker(ctx, name);
    const state = worker && (await getOrCreateWorkerState(ctx, worker));
    if (!worker || !state) {
      ctx.log.debug(`[loop] "${name}" worker not found or state missing`);
      return; // worker was deleted
    }

    if (state.generation !== generation) {
      ctx.log.debug(
        `[loop] "${name}" superseded (gen ${generation} !== ${state.generation})`,
      );
      return;
    }

    const now = Date.now();
    // The cursor is sent once a batch has returned one.
    const queryArgs: BatchQueryArgs<Value> = {
      name,
      ...(state.cursor !== undefined ? { cursor: state.cursor } : {}),
    };
    const queryRef = worker.workQuery as unknown as FunctionHandle<
      "query",
      BatchQueryArgs<Value>,
      BatchResult<Value, Value>
    >;

    // Stale snapshot read: no OCC dependency, so concurrent inserts while we
    // drain don't force this loop to retry. The query's snapshot may be older
    // than the worker mutation's, but includes this worker's committed writes
    // from previous rounds. Revalidate rows when processing depends on changes
    // by other writers. If the query or worker mutation throws, this loop fails
    // (and doesn't reschedule) — the monitor restarts it.
    const result = await ctx.runQuery(queryRef, queryArgs, {
      useStaleSnapshot: true,
    });

    // ── There's work: run the worker mutation, then reschedule. ──
    if (result && "batch" in result) {
      const mutationRef = worker.workerMutation as unknown as FunctionHandle<
        "mutation",
        any,
        WorkerResult<Value>
      >;
      const ret = await ctx.runMutation(mutationRef, result.batch);
      const debounceMs = nonNegative(ret?.debounceMs) ?? 0;
      // The mutation shares this transaction, so the cursor commits with the
      // batch. A cursor from the mutation wins over the query's: it knows how
      // far the work actually got.
      const cursor = ret?.cursor !== undefined ? ret.cursor : result.cursor;
      await continueRunning(ctx, worker, debounceMs, {
        lastWorkTs: now,
        cursor,
        // A wait the worker asked for, which `runBy` alarms respect.
        ...(debounceMs > 0 ? { holdUntil: now + debounceMs } : {}),
      });
      return;
    }

    // —— No work - before going idle or setting a timeout, cool down. ——
    const pollIntervalMs =
      nonNegative(result.pollIntervalMs) ?? DEFAULT_POLL_INTERVAL_MS;
    if (now < state.lastWorkTs + (result.cooldownMs ?? DEFAULT_COOLDOWN_MS)) {
      await continueRunning(ctx, worker, pollIntervalMs);
      return;
    }

    // ── Confirm with a real (dependency-taking) read before going idle. ──
    // Captures races with concurrent writes: both work due right now and an
    // updated `timeoutMs` (e.g. a newly inserted future item that the stale
    // snapshot didn't see yet).
    const confirm = await ctx.runQuery(queryRef, queryArgs);
    if (confirm && "batch" in confirm) {
      ctx.log.warn(`[loop] ${worker.name} snapshot query mismatch`);
      await continueRunning(ctx, worker, 0);
      return;
    }

    // ── The confirming query told us when to try again. ──
    const confirmPollIntervalMs =
      nonNegative(confirm?.pollIntervalMs) ?? DEFAULT_POLL_INTERVAL_MS;
    const idleTimeoutMs =
      confirm?.kind === "idle" ? nonNegative(confirm.timeoutMs) : undefined;
    if (idleTimeoutMs != null) {
      if (
        idleTimeoutMs <= RUNNING_THRESHOLD_MS ||
        idleTimeoutMs <= confirmPollIntervalMs
      ) {
        // May as well stay running.
        await continueRunning(ctx, worker, idleTimeoutMs);
      } else {
        // debounce 0: a ping can interrupt the sleep at any time.
        await scheduleWaiting(ctx, worker, idleTimeoutMs);
      }
      return;
    }

    // ── No work and no time to retry, so go fully idle. ──
    await goIdle(ctx, worker, state);
    ctx.log.debug(`[loop] "${name}" → idle`);
  },
});

/** Runs the loop now if it's still asleep past a ping's `runBy`. See kick.ts. */
export const alarm = internalMutation({
  args: { name: v.string(), generation: v.optional(v.int64()) },
  returns: v.null(),
  handler: async (ctx, { name, generation }) => {
    await alarmHelper(ctx, name, generation);
    return null;
  },
});
