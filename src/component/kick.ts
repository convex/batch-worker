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
  },
): Promise<void> {
  const worker = await getWorker(ctx, args.name);

  if (!worker) {
    const delayMs = debounceOf(args.config);
    const stateId = await ctx.db.insert("workerState", {
      generation: 0n,
      lastWorkTs: 0,
    });
    const workerId = await ctx.db.insert("workers", {
      name: args.name,
      workQuery: args.workQuery,
      workerMutation: args.workerMutation,
      config: args.config ?? {},
      status: { kind: "running" },
      stateId,
    });
    const worker = (await ctx.db.get("workers", workerId))!;
    await scheduleLoopRun(ctx, worker, {
      delayMs,
      bumpWorkTs: true,
      waitStartMs: Date.now(),
    });
    return;
  }

  const previousDelayMs = debounceOf(worker.config);
  if (
    args.workQuery !== worker.workQuery ||
    args.workerMutation !== worker.workerMutation ||
    (args.config &&
      (args.config.debounceMs !== worker.config.debounceMs ||
        args.config.monitorLagMs !== worker.config.monitorLagMs))
  ) {
    worker.workQuery = args.workQuery;
    worker.workerMutation = args.workerMutation;
    if (args.config) {
      worker.config = args.config;
    }
    await ctx.db.replace("workers", worker._id, worker);
  }
  // Read after the replace: a ping without config keeps the stored debounce.
  const delayMs = debounceOf(worker.config);
  // The debounce is the longest a woken worker sleeps, so a shorter one may
  // pull a pending run earlier, even while running.
  const debounceDecreased = delayMs < previousDelayMs;
  if (
    worker.status.kind === "stopped" ||
    (worker.status.kind === "running" && !debounceDecreased)
  ) {
    ctx.log.debug(`[ping] "${worker.name}" ${worker.status.kind} — no-op`);
    return;
  }
  await wake(ctx, worker, { delayMs });
}

/** How long a ping waits before the first batch, for the given config. */
function debounceOf(config: Partial<Config> | undefined): number {
  return nonNegative(config?.debounceMs) ?? DEFAULT_CONFIG.debounceMs;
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
  await wake(ctx, worker, { delayMs: debounceOf(worker.config) });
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
    });
  }
  await cancelMonitor(ctx, state);
  await ctx.db.patch("workers", worker._id, { status: { kind: "stopped" } });
}

// ── Waking the loop ────────────────────────────────────────────────────────

/**
 * Wake a worker on ping/start: mark it running and make sure a loop run is
 * scheduled no later than `delayMs` after its wait began. If one already is,
 * keep it (canceling would only delay work); otherwise cancel and reschedule.
 *
 * The wait begins now, unless a running worker already recorded when an
 * earlier wake began it. A ping that lowers the debounce then counts the
 * shorter one from that start, and runs now if it has already passed.
 */
async function wake(
  ctx: MutationCtx,
  worker: Doc<"workers">,
  { delayMs }: { delayMs: number },
): Promise<void> {
  const state = await getOrCreateWorkerState(ctx, worker);
  const now = Date.now();
  const loop =
    state.runnerId &&
    (await ctx.db.system.get("_scheduled_functions", state.runnerId));
  // Runs the loop scheduled itself record no start, so those count from now.
  const waitStartMs =
    (worker.status.kind === "running" ? state.waitStartMs : undefined) ?? now;
  const targetTime = Math.max(now, waitStartMs + delayMs);
  await ctx.db.patch("workers", worker._id, { status: { kind: "running" } });
  // Rescheduling would run at `targetTime`; if the pending run is already that
  // soon (or imminent), canceling it would only delay work.
  if (
    loop?.state.kind === "pending" &&
    loop.scheduledTime <= Math.max(targetTime, now + RUNNING_THRESHOLD_MS)
  ) {
    ctx.log.debug(
      `[wake] "${worker.name}" already scheduled to run sooner — keeping it`,
    );
    // The kept run gets a fresh cooldown window too.
    await ctx.db.patch("workerState", state._id, {
      lastWorkTs: Math.max(state.lastWorkTs, loop.scheduledTime),
      waitStartMs,
    });
    return;
  }
  ctx.log.debug(`[wake] "${worker.name}" interrupting wait`);
  if (loop) await cancelIfPending(ctx, loop._id);
  await scheduleLoopRun(ctx, worker, {
    delayMs: targetTime - now,
    bumpWorkTs: true,
    waitStartMs,
  });
}

// ── Scheduling the loop ────────────────────────────────────────────────────

/** Re-run the loop after `delayMs`, staying in the running state. */
export async function continueRunning(
  ctx: MutationCtx,
  worker: Doc<"workers">,
  delayMs: number,
  opts?: { bumpWorkTs?: true; cursor?: Value | undefined },
): Promise<void> {
  if (worker.status.kind !== "running") {
    await ctx.db.patch("workers", worker._id, { status: { kind: "running" } });
    // Entering running starts a fresh cooldown window.
    opts = { ...opts, bumpWorkTs: true };
  }
  await scheduleLoopRun(ctx, worker, {
    ...opts,
    delayMs,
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
): Promise<void> {
  await scheduleLoopRun(ctx, worker, { delayMs: timeoutMs });
  await ctx.db.patch("workers", worker._id, { status: { kind: "idle" } });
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
  });
  await cancelMonitor(ctx, state);
  await ctx.db.patch("workers", worker._id, { status: { kind: "idle" } });
}

async function scheduleLoopRun(
  ctx: MutationCtx,
  worker: Doc<"workers">,
  opts: {
    delayMs: number;
    bumpWorkTs?: true;
    cursor?: Value | undefined;
    // Set by a wake. Left out, the run has no recorded wait start.
    waitStartMs?: number;
  },
): Promise<void> {
  const state = await getOrCreateWorkerState(ctx, worker);
  const generation = state.generation + 1n;
  const targetTime = Date.now() + opts.delayMs;
  const runnerId = await ctx.scheduler.runAt(targetTime, internal.loop.loop, {
    name: worker.name,
    generation,
  });
  // The cursor rides along on the patch this already does every iteration.
  // `undefined` leaves the stored cursor as it was.
  await ctx.db.patch("workerState", state._id, {
    generation,
    runnerId,
    ...(opts.bumpWorkTs
      ? { lastWorkTs: targetTime }
      : // Ensure lastWork is never beyond when the loop executes
        { lastWorkTs: Math.min(state.lastWorkTs, targetTime) }),
    waitStartMs: opts.waitStartMs,
    ...(opts.cursor !== undefined ? { cursor: opts.cursor } : {}),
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
  if (state.monitorId && !close) return;

  if (state.monitorId) await cancelIfPending(ctx, state.monitorId);
  // Clamp to the future in case loopRunAtMs is stale (e.g. a stuck runner's
  // scheduledTime).
  const desiredAt = Math.max(loopRunAtMs, now) + lag;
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
