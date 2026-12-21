import type { Value } from "convex/values";
import { internal } from "./_generated/api.js";
import type { Doc, Id } from "./_generated/dataModel.js";
import type { MutationCtx, QueryCtx } from "./functions.js";
import {
  type Config,
  DEFAULT_CONFIG,
  nonNegative,
  MONITOR_REFRESH_WITHIN_MS,
  RUNNING_THRESHOLD_MS,
  MONITOR_LAG_MS,
  ALARM_SLACK_MS,
} from "./shared.js";

export async function getWorker(ctx: QueryCtx, name: string) {
  return ctx.db
    .query("workers")
    .withIndex("name", (q) => q.eq("name", name))
    .unique();
}

export async function getOrCreateWorkerState(
  ctx: MutationCtx,
  worker: Doc<"workers">,
) {
  const state = await ctx.db.get("workerState", worker.stateId);
  if (state) return state;
  worker.stateId = await ctx.db.insert("workerState", {
    generation: 0n,
    lastWorkTs: 0,
  });
  await ctx.db.patch("workers", worker._id, { stateId: worker.stateId });
  return (await ctx.db.get("workerState", worker.stateId))!;
}

// ── Public entry points (ping / start / stop) ──────────────────────────────

/**
 * Register-or-refresh a worker and make sure it's running. Carries the work
 * query/mutation + config; creates the worker on first call. Call it right
 * after inserting work.
 *
 * Cheap and OCC-friendly: when the loop is already running it only reads the
 * `workers` doc and returns.
 */
export async function ping(
  ctx: MutationCtx,
  args: {
    name: string;
    workQuery: string;
    workerMutation: string;
    config?: Partial<Config> | undefined;
    runBy?: number | undefined;
  },
): Promise<void> {
  if (args.runBy !== undefined && !Number.isFinite(args.runBy)) {
    throw new Error(
      `[ping] runBy must be a finite timestamp, got ${args.runBy}`,
    );
  }
  const worker = await getWorker(ctx, args.name);

  if (!worker) {
    const now = Date.now();
    const delayMs =
      nonNegative(args.config?.debounceMs) ?? DEFAULT_CONFIG.debounceMs;
    const waitUntilRunBy =
      args.runBy !== undefined && args.runBy > now + RUNNING_THRESHOLD_MS;
    const effectiveDelayMs =
      args.runBy !== undefined
        ? Math.min(delayMs, Math.max(0, args.runBy - now))
        : delayMs;
    const stateId = await ctx.db.insert("workerState", {
      generation: 0n,
      lastWorkTs: 0,
    });
    const workerId = await ctx.db.insert("workers", {
      name: args.name,
      workQuery: args.workQuery,
      workerMutation: args.workerMutation,
      config: args.config ?? {},
      status: { kind: waitUntilRunBy ? "idle" : "running" },
      stateId,
    });
    const created = (await ctx.db.get("workers", workerId))!;
    await scheduleLoopRun(ctx, created, {
      delayMs: waitUntilRunBy ? args.runBy! - now : effectiveDelayMs,
    });
    return;
  }

  // The debounce a pending wake may have been scheduled with, before this
  // ping changes it.
  const previousDebounceMs =
    nonNegative(worker.config.debounceMs) ?? DEFAULT_CONFIG.debounceMs;
  const monitorLagChanged =
    args.config !== undefined &&
    args.config.monitorLagMs !== worker.config.monitorLagMs;
  if (
    args.workQuery !== worker.workQuery ||
    args.workerMutation !== worker.workerMutation ||
    (args.config &&
      (args.config.debounceMs !== worker.config.debounceMs ||
        monitorLagChanged))
  ) {
    worker.workQuery = args.workQuery;
    worker.workerMutation = args.workerMutation;
    if (args.config) {
      worker.config = args.config;
    }
    await ctx.db.replace("workers", worker._id, worker);
  }
  if (worker.status.kind === "running" && args.runBy !== undefined) {
    // A running loop's next run is at most a second away, or its debounce
    // after a wake (or a poll interval its query chose). A deadline sooner
    // than that gets an alarm, which checks the loop when it fires. The ping
    // reads nothing the loop writes, so it can't conflict with a draining
    // loop.
    // Skips a non-finite stored debounce, which would make this NaN.
    const horizonMs = Math.max(
      RUNNING_THRESHOLD_MS,
      ...[
        previousDebounceMs,
        nonNegative(worker.config.debounceMs) ?? DEFAULT_CONFIG.debounceMs,
      ].filter(Number.isFinite),
    );
    if (args.runBy < Date.now() + horizonMs) {
      await setAlarm(ctx, worker, args.runBy);
    }
    return;
  }
  if (worker.status.kind !== "idle") {
    ctx.log.debug(`[ping] "${worker.name}" ${worker.status.kind} — no-op`);
    return;
  }
  await wake(ctx, worker, {
    runBy: args.runBy,
    monitorLagChanged,
  });
}

/**
 * Resume an existing worker (e.g. after `stop`) using its stored handles and
 * config. No-ops if the worker was never created with `ping`.
 */
export async function start(ctx: MutationCtx, name: string): Promise<void> {
  const worker = await getWorker(ctx, name);
  if (!worker) return;
  const status = worker.status;
  if (status.kind !== "stopped") {
    ctx.log.debug(`[start] "${worker.name}" ${status.kind} — no-op`);
    return;
  }
  await wake(ctx, worker);
}

/**
 * Manual recovery: cancel whatever is scheduled and start a fresh loop run
 * and monitor, from any status (including stopped). Use when the worker is
 * wedged, e.g. after its scheduled functions were canceled from the dashboard
 * or the monitor itself died, leaving status "running" so pings no-op.
 */
export async function kick(ctx: MutationCtx, name: string): Promise<void> {
  const worker = await getWorker(ctx, name);
  if (!worker) return;
  const state = await getOrCreateWorkerState(ctx, worker);
  if (state.runnerId) await cancelIfPending(ctx, state.runnerId);
  // Clear the monitor state so scheduleLoopRun arms a fresh monitor even if
  // monitorRunAtMs still looks healthy.
  await cancelMonitor(ctx, state);
  await ctx.db.patch("workers", worker._id, { status: { kind: "running" } });
  await scheduleLoopRun(ctx, worker, { delayMs: 0 });
}

/**
 * Stop the worker: cancel its loop and monitor and mark it idle.
 * Only `start` will resume it.
 */
export async function stop(ctx: MutationCtx, name: string): Promise<void> {
  const worker = await getWorker(ctx, name);
  if (!worker) return;
  const state = await getOrCreateWorkerState(ctx, worker);
  if (state?.runnerId) {
    await cancelIfPending(ctx, state.runnerId);
    await ctx.db.patch("workerState", state._id, {
      runnerId: undefined,
      generation: state.generation + 1n,
      holdUntil: undefined,
    });
  }
  await cancelMonitor(ctx, state);
  await ctx.db.patch("workers", worker._id, { status: { kind: "stopped" } });
}

// ── Waking the loop ────────────────────────────────────────────────────────

/**
 * Wake a worker on ping/start: mark it running and make sure a loop run is
 * scheduled within the debounce window. If one already is, keep it (canceling
 * would only delay work); otherwise cancel and reschedule for `now +
 * debounceMs`.
 */
async function wake(
  ctx: MutationCtx,
  worker: Doc<"workers">,
  opts?: { runBy?: number | undefined; monitorLagChanged?: boolean },
): Promise<void> {
  const runBy = opts?.runBy;
  const state = await getOrCreateWorkerState(ctx, worker);
  const now = Date.now();
  const loop =
    state.runnerId &&
    (await ctx.db.system.get("_scheduled_functions", state.runnerId));
  // Possibly wait for a debounce window before running
  const delayMs =
    nonNegative(worker.config.debounceMs) ?? DEFAULT_CONFIG.debounceMs;

  if (runBy !== undefined) {
    const hasPending = loop?.state.kind === "pending";
    // Already scheduled to run at or before `runBy` — leave the sleeping loop
    // alone without writing `workers` or `workerState`, so later pings can
    // still pull it earlier and concurrent pings don't OCC-conflict.
    if (hasPending && loop.scheduledTime <= runBy) {
      if (opts?.monitorLagChanged) {
        await ensureMonitored(ctx, worker, loop.scheduledTime);
      }
      ctx.log.debug(
        `[wake] "${worker.name}" already scheduled by ${runBy} — no-op`,
      );
      return;
    }
    // Asleep past `runBy`: set an alarm for `runBy` rather than moving the
    // loop's run. Moving it would rewrite `workerState`, which every
    // concurrent hinted ping has just read, so a burst of earlier deadlines
    // would conflict with each other.
    if (hasPending) {
      if (opts?.monitorLagChanged) {
        await ensureMonitored(ctx, worker, loop.scheduledTime);
      }
      await setAlarm(ctx, worker, runBy, state.generation);
      return;
    }
    // Fully idle, with no runner to recover: sleep until `runBy` rather than
    // waking now, unless it's about due.
    if (!state.runnerId && runBy > now + RUNNING_THRESHOLD_MS) {
      ctx.log.debug(`[wake] "${worker.name}" scheduling wait until ${runBy}`);
      await scheduleWaiting(ctx, worker, runBy - now);
      return;
    }
  }

  const effectiveDelayMs =
    runBy !== undefined ? Math.min(delayMs, Math.max(0, runBy - now)) : delayMs;
  await ctx.db.patch("workers", worker._id, { status: { kind: "running" } });
  // Rescheduling would run at `now + delayMs`; if the pending run is already
  // sooner than that (or imminent), canceling it would only delay work. A
  // `runBy` reaching here has no pending run (fully idle or dead runner).
  if (
    runBy === undefined &&
    loop?.state.kind === "pending" &&
    loop.scheduledTime < now + Math.max(effectiveDelayMs, RUNNING_THRESHOLD_MS)
  ) {
    ctx.log.debug(
      `[wake] "${worker.name}" already scheduled to run sooner — keeping it`,
    );
    // The kept run gets a fresh cooldown window too.
    await ctx.db.patch("workerState", state._id, {
      lastWorkTs: Math.max(state.lastWorkTs, loop.scheduledTime),
    });
    return;
  }
  ctx.log.debug(`[wake] "${worker.name}" interrupting wait`);
  if (loop) await cancelIfPending(ctx, loop._id);
  await scheduleLoopRun(ctx, worker, {
    delayMs: effectiveDelayMs,
    lastWorkTs: now + effectiveDelayMs,
  });
}

// ── Alarms for `runBy` ─────────────────────────────────────────────────────

/**
 * Schedule an `alarm` at `runBy`. It's a new scheduled function and nothing
 * else, so it can't conflict with other pings.
 */
async function setAlarm(
  ctx: MutationCtx,
  worker: Doc<"workers">,
  runBy: number,
  generation?: bigint,
): Promise<void> {
  ctx.log.debug(`[ping] "${worker.name}" alarm at ${runBy}`);
  await ctx.scheduler.runAt(Math.max(Date.now(), runBy), internal.loop.alarm, {
    name: worker.name,
    ...(generation !== undefined ? { generation } : {}),
  });
}

/**
 * At a ping's `runBy`: run the loop now if its next run is still later, or if
 * its runner died. Usually the loop has already run by then (an earlier
 * alarm, or its own sleep ended at this deadline), so this reads and does
 * nothing.
 */
export async function alarm(
  ctx: MutationCtx,
  name: string,
  generation?: bigint,
): Promise<void> {
  const worker = await getWorker(ctx, name);
  if (!worker || worker.status.kind === "stopped") return;
  const state = await ctx.db.get("workerState", worker.stateId);
  // No runner: the loop went fully idle after this deadline's ping committed.
  // Its confirming read saw the deadline's work, so as long as the work query
  // reports future work as `timeoutMs`, nothing was left.
  if (!state?.runnerId) return;
  const loop = await ctx.db.system.get("_scheduled_functions", state.runnerId);
  // The runner died (its run failed, or was canceled from outside). Restart
  // it, as a ping would, but not before a wait the worker mutation asked for.
  if (loop?.state.kind !== "pending") {
    ctx.log.debug(`[alarm] "${worker.name}" restarting a dead loop`);
    const holdMs = Math.max(0, (state.holdUntil ?? 0) - Date.now());
    await continueRunning(ctx, worker, holdMs, {
      ...(holdMs > 0 ? { holdUntil: state.holdUntil } : {}),
    });
    return;
  }
  // The loop has gone back to sleep since this alarm's ping saw it asleep.
  // Its confirming read ran after that ping committed, so its wake-up already
  // accounts for this deadline (or the work behind it is gone).
  if (
    generation !== undefined &&
    state.generation !== generation &&
    worker.status.kind === "idle"
  ) {
    return;
  }
  const now = Date.now();
  if (loop.scheduledTime <= now + ALARM_SLACK_MS) return;
  // The worker mutation asked for this wait.
  if (state.holdUntil !== undefined && state.holdUntil > now) return;
  ctx.log.debug(`[alarm] "${worker.name}" running the loop early`);
  await cancelIfPending(ctx, loop._id);
  // A wake's debounce set `lastWorkTs` to when it would have run. Cutting it
  // short starts the cooldown now, or the loop would poll until then.
  await continueRunning(ctx, worker, 0, {
    lastWorkTs: Math.min(state.lastWorkTs, now),
  });
}

// ── Scheduling the loop ────────────────────────────────────────────────────

/** Re-run the loop after `delayMs`, staying in the running state. */
export async function continueRunning(
  ctx: MutationCtx,
  worker: Doc<"workers">,
  delayMs: number,
  opts?: {
    lastWorkTs?: number | undefined;
    cursor?: Value | undefined;
    holdUntil?: number | undefined;
  },
): Promise<void> {
  let lastWorkTs = opts?.lastWorkTs;
  if (worker.status.kind !== "running") {
    await ctx.db.patch("workers", worker._id, { status: { kind: "running" } });
    // Entering running starts a fresh cooldown window.
    lastWorkTs = Math.max(lastWorkTs ?? 0, Date.now() + delayMs);
  }
  await scheduleLoopRun(ctx, worker, {
    delayMs,
    lastWorkTs,
    cursor: opts?.cursor,
    holdUntil: opts?.holdUntil,
  });
}

/**
 * Sleep until `now + timeoutMs`, ignoring pings until `now + debounceMs` and
 * letting them interrupt afterward.
 */
export async function scheduleWaiting(
  ctx: MutationCtx,
  worker: Doc<"workers">,
  timeoutMs: number,
  lastWorkTs?: number,
): Promise<void> {
  await scheduleLoopRun(ctx, worker, {
    delayMs: timeoutMs,
    lastWorkTs,
  });
  if (worker.status.kind !== "idle") {
    await ctx.db.patch("workers", worker._id, { status: { kind: "idle" } });
  }
}

/** Stop looping: mark idle and cancel the monitor. */
export async function goIdle(
  ctx: MutationCtx,
  worker: Doc<"workers">,
  state: Doc<"workerState">,
): Promise<void> {
  await ctx.db.patch("workerState", state._id, {
    generation: state.generation + 1n,
    runnerId: undefined,
    holdUntil: undefined,
  });
  await cancelMonitor(ctx, state);
  await ctx.db.patch("workers", worker._id, { status: { kind: "idle" } });
}

async function scheduleLoopRun(
  ctx: MutationCtx,
  worker: Doc<"workers">,
  opts: {
    delayMs: number;
    lastWorkTs?: number | undefined;
    cursor?: Value | undefined;
    holdUntil?: number | undefined;
  },
): Promise<void> {
  const state = await getOrCreateWorkerState(ctx, worker);
  const generation = state.generation + 1n;
  const runnerId = await ctx.scheduler.runAfter(
    opts.delayMs,
    internal.loop.loop,
    { name: worker.name, generation },
  );
  // The cursor rides along on the patch this already does every iteration.
  // `undefined` leaves the stored cursor as it was.
  await ctx.db.patch("workerState", state._id, {
    generation,
    runnerId,
    ...(opts.lastWorkTs !== undefined ? { lastWorkTs: opts.lastWorkTs } : {}),
    ...(opts.cursor !== undefined ? { cursor: opts.cursor } : {}),
    holdUntil: opts.holdUntil,
  });

  // await ctx.db.patch("workers", worker._id, { status: worker.status });
  await ensureMonitored(ctx, worker, Date.now() + opts.delayMs);
}

// ── Monitor ────────────────────────────────────────────────────────────────

/**
 * Keep the monitor scheduled ~`monitorLagMs` after the loop's next run. Only
 * reschedules when the monitor is missing or about to fire, so a healthy
 * fast-looping worker pushes it back roughly once a minute rather than every
 * iteration.
 */
export async function ensureMonitored(
  ctx: MutationCtx,
  worker: Doc<"workers">,
  loopRunAtMs: number,
): Promise<void> {
  const state = await ctx.db.get("workerState", worker.stateId);
  if (!state) return;

  const lag = Math.max(
    MONITOR_REFRESH_WITHIN_MS,
    worker.config.monitorLagMs ?? MONITOR_LAG_MS,
  );

  const now = Date.now();
  // If the monitor lag is short, just use half of it.
  const gracePeriod = Math.min(lag / 2, MONITOR_REFRESH_WITHIN_MS);
  const close =
    state.monitorRunAtMs == null || state.monitorRunAtMs <= now + gracePeriod;
  // Clamp to the future in case loopRunAtMs is stale (e.g. a stuck runner's
  // scheduledTime).
  const desiredAt = Math.max(loopRunAtMs, now) + lag;
  // Also move it earlier when the loop's next run moved earlier (an alarm or
  // a ping cutting a long sleep short), or it would trail the old sleep.
  const late = state.monitorRunAtMs != null && state.monitorRunAtMs > desiredAt;
  if (state.monitorId && !close && !late) return;

  if (state.monitorId) await cancelIfPending(ctx, state.monitorId);
  const monitorId = await ctx.scheduler.runAt(
    desiredAt,
    internal.monitor.monitor,
    { name: worker.name },
  );
  await ctx.db.patch("workerState", worker.stateId, {
    monitorId,
    monitorRunAtMs: desiredAt,
  });
}

export async function cancelMonitor(
  ctx: MutationCtx,
  state: Doc<"workerState">,
): Promise<void> {
  if (state.monitorId) await cancelIfPending(ctx, state.monitorId);
  if (state.monitorId || state.monitorRunAtMs != null) {
    await ctx.db.patch("workerState", state._id, {
      monitorId: undefined,
      monitorRunAtMs: undefined,
    });
  }
}

async function cancelIfPending(
  ctx: MutationCtx,
  id: Id<"_scheduled_functions">,
): Promise<void> {
  const fn = await ctx.db.system.get("_scheduled_functions", id);
  if (fn && fn.state.kind === "pending") {
    await ctx.scheduler.cancel(id);
  }
}
