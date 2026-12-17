import {
  asObjectValidator,
  v,
  type Infer,
  type PropertyValidators,
  type Validator,
} from "convex/values";

export const MS = 1;
export const SECOND = 1000 * MS;
export const MINUTE = 60 * SECOND;

// Delays at or below this are treated as the loop being "running" (a ping is a
// no-op — the work will be picked up imminently). Longer delays put the loop in
// a "waiting" state that a ping can interrupt. Also the boundary between the
// short cooldown poll and a long sleep.
export const RUNNING_THRESHOLD_MS = 1 * SECOND;
// The monitor is scheduled this long after the loop's next run, so it only
// fires if the loop fails to run (and reschedule the monitor) on time.
export const MONITOR_LAG_MS = 60 * SECOND;
// Refresh the monitor when it would otherwise fire within this window — keeps
// it trailing the loop without rescheduling on every iteration.
export const MONITOR_REFRESH_WITHIN_MS = 10 * SECOND;
// How far past its scheduledTime a pending loop run may be before it's
// presumed stuck rather than delayed by scheduler backlog.
export const STUCK_RUNNER_GRACE_MS = 60 * SECOND;

/**
 * Reads a delay the app gave the loop (a debounce, poll interval or timeout).
 * The validators accept any number, but the scheduler throws on a negative
 * one, which would fail the loop on every attempt. So a negative delay counts
 * as 0.
 */
export function nonNegative(ms: number | undefined): number | undefined {
  return ms === undefined ? undefined : Math.max(0, ms);
}

/**
 * Configuration for a worker's main loop.
 */
export const vConfig = v.object({
  /**
   * How long the loop waits before its first batch after being started from
   * idle. Lets a burst of inserts accumulate so they're processed together.
   */
  debounceMs: v.number(),
  /**
   * How long after the loop's scheduled run the monitor is scheduled. The
   * monitor restarts the loop if it didn't run (and push the monitor back) by
   * then — this is also the effective retry cadence when the work query or
   * worker mutation throws.
   */
  monitorLagMs: v.number(),
});
export type Config = Infer<typeof vConfig>;

export const DEFAULT_CONFIG: Config = {
  debounceMs: 0,
  monitorLagMs: MONITOR_LAG_MS,
};

/**
 * The run state of a worker, on the `workers` doc. Written only on transitions
 * (and the occasional monitor refresh), so `ping`/`start` can read it on every
 * insert without OCC-conflicting with the fast-looping loop.
 *
 * - `idle`: no loop is scheduled, or it's sleeping on a timeout. `ping` wakes.
 * - `running`: loop is executing or scheduled to run soon.  `ping` no-ops.
 */
export const vStatus = v.union(
  v.object({ kind: v.literal("idle") }),
  v.object({ kind: v.literal("running") }),
  v.object({ kind: v.literal("stopped") }),
);
export type Status = Infer<typeof vStatus>;

// ── The work query / worker mutation contract ──────────────────────────────

/**
 * A commit-timestamp cursor, as written by `ctx.db.vars.commitTs` and read back
 * as a `bigint`. This is the cursor type of the deprecated standalone
 * validators.
 *
 * @deprecated Pass `cursor: v.commitTs()` to
 * {@link defineBatchWorkerValidators} instead.
 */
export const vDefaultCursor = v.commitTs();
export type DefaultCursor = Infer<typeof vDefaultCursor>;

/**
 * The args your work query receives: the worker's `name` (so a single query
 * function can serve multiple named queues) and the `cursor` this worker last
 * committed, if any.
 *
 * @deprecated Use {@link defineBatchWorkerValidators} to obtain all four
 * argument and return validators, so the batch shape and the cursor type match
 * between the query and the mutation.
 */
export const vBatchQueryArgs = v.object({
  name: v.string(),
  cursor: v.optional(vDefaultCursor),
});
export type BatchQueryArgs<Cursor = DefaultCursor> = {
  name: string;
  cursor?: Cursor;
};

const vIdleResult = v.object({
  kind: v.literal("idle"),
  /**
   * How long the loop keeps polling an idle queue before going fully idle.
   * Helps avoid unnecessary workers state write conflicts.
   */
  cooldownMs: v.optional(v.number()),
  /**
   * How long to wait between running the query again while cooling down.
   */
  pollIntervalMs: v.optional(v.number()),
  /**
   * Once cooled down, run again by this long from now at the latest. A ping
   * interrupts and runs sooner. If omitted, the loop goes fully idle and
   * only a ping/start wakes it.
   */
  timeoutMs: v.optional(v.number()),
});

/**
 * What your work query returns: either a batch of work to process, or an
 * explicit `idle` (optionally with a `timeoutMs` hint for when to check again
 * — e.g. when the next item is scheduled).
 *
 * The query may read an older snapshot than the worker mutation, but each round
 * sees this worker's committed writes from previous rounds. Re-fetch by ID when
 * processing depends on changes by other writers. Values can be passed through
 * when they cannot change before processing or older values are acceptable.
 *
 * If the query pages through data that stays in place (rather than the worker
 * deleting or claiming what it processes), return a `cursor` alongside a batch
 * saying how far this batch got. The component commits it with the batch, and
 * hands it back as `args.cursor` on the next call so the scan resumes there. It
 * is committed only if the worker mutation commits.
 *
 * `idle` ends the loop until a ping wakes it, so it carries no cursor. To skip
 * past a stretch you scanned and found nothing to do in, return `work` with an
 * empty batch and the advanced cursor.
 */
function vBatchResultFor<
  B extends Validator<any, "required", any> | PropertyValidators,
  C extends Validator<any, "required", any>,
>(batch: B, cursor: C) {
  return v.union(
    v.object({
      kind: v.optional(v.literal("work")),
      batch: asObjectValidator(batch),
      cursor: v.optional(cursor),
    }),
    vIdleResult,
  );
}

/** {@link vBatchResultFor} for a worker without a cursor. */
function vCursorlessBatchResultFor<
  B extends Validator<any, "required", any> | PropertyValidators,
>(batch: B) {
  return v.union(
    v.object({
      kind: v.optional(v.literal("work")),
      batch: asObjectValidator(batch),
    }),
    vIdleResult,
  );
}

/**
 * Builds the validator for what your work query returns: a batch with an
 * optional commit-timestamp `cursor`, or `idle`.
 *
 * @deprecated Use {@link defineBatchWorkerValidators} to obtain all four
 * argument and return validators, so the batch shape and the cursor type match
 * between the query and the mutation.
 */
export function vBatchResult<
  B extends Validator<any, "required", any> | PropertyValidators,
>(batch: B) {
  return vBatchResultFor(batch, vDefaultCursor);
}

/**
 * What a work query returns: a `batch` of work to process, or `idle` with an
 * optional `timeoutMs` hint for when to look again.
 *
 * @typeParam Batch - the shape passed to your worker mutation.
 */
export type BatchResult<Batch, Cursor = DefaultCursor> =
  | {
      kind?: "work";
      batch: Batch;
      /**
       * How far this batch got. Committed with the batch and passed to the
       * next query call as `args.cursor`. Omit to leave the cursor untouched.
       */
      cursor?: Cursor;
    }
  | {
      kind: "idle";
      /**
       * How long the loop keeps polling an idle queue before going fully idle.
       * Helps avoid unnecessary workers state write conflicts.
       */
      cooldownMs?: number;
      /**
       * How long to wait between running again while cooling down.
       */
      pollIntervalMs?: number;
      /**
       * The maximum time it should go idle for when no pings occur.
       */
      timeoutMs?: number;
    };

/**
 * What a worker mutation may return to steer the loop. Returning nothing (or
 * null) re-runs immediately (drain as fast as possible).
 */
function vWorkerResultFor<C extends Validator<any, "required", any>>(
  cursor: C,
) {
  return v.union(
    v.null(),
    v.object({
      /**
       * Don't run again — and ignore pings — for at least this long. Use to
       * debounce / batch.
       */
      debounceMs: v.optional(v.number()),
      /**
       * Overrides the cursor the work query returned. Return one when the batch
       * made partial progress and you can derive how far it got, e.g. from a
       * per-item timestamp carried in the batch.
       */
      cursor: v.optional(cursor),
    }),
  );
}

/** {@link vWorkerResultFor} for a worker without a cursor. */
const vCursorlessWorkerResult = v.union(
  v.null(),
  v.object({
    /**
     * Don't run again — and ignore pings — for at least this long. Use to
     * debounce / batch.
     */
    debounceMs: v.optional(v.number()),
  }),
);

/**
 * What a worker mutation may return to steer the loop.
 *
 * @deprecated Use {@link defineBatchWorkerValidators} to obtain all four
 * argument and return validators, so the batch shape and the cursor type match
 * between the query and the mutation.
 */
export const vWorkerResult = vWorkerResultFor(vDefaultCursor);
export type WorkerResult<Cursor = DefaultCursor> = null | {
  debounceMs?: number;
  cursor?: Cursor;
};

/**
 * Builds all four of a worker's argument and return validators from a single
 * declaration, so the batch shape and the cursor type match between the work
 * query and the worker mutation.
 *
 * Pass `cursor` only if the work query paginates through data that stays in
 * place, e.g. `v.commitTs()` for a scan over a commit-timestamp index. Without
 * one, the query args are just `{ name }` and neither function can return a
 * cursor: a worker that deletes or claims what it processes can simply read
 * from the front each time.
 *
 * @example
 * ```ts
 * const { vQueryArgs, vQueryReturns, vMutationArgs, vMutationReturns } =
 *   defineBatchWorkerValidators({
 *     batch: { ids: v.array(v.id("tasks")) },
 *     cursor: v.commitTs(), // optional; omit if you don't paginate
 *   });
 *
 * export const getBatch = internalQuery({
 *   args: vQueryArgs,
 *   returns: vQueryReturns,
 *   handler: async (ctx, { cursor }) => ...,
 * });
 *
 * export const processBatch = internalMutation({
 *   args: vMutationArgs,
 *   returns: vMutationReturns,
 *   handler: async (ctx, { ids }) => ...,
 * });
 * ```
 */
export function defineBatchWorkerValidators<
  B extends Validator<any, "required", any> | PropertyValidators,
  C extends Validator<any, "required", any>,
>(spec: {
  batch: B;
  cursor: C;
}): {
  /** Your work query's `args`: `{ name, cursor? }`. */
  vQueryArgs: ReturnType<typeof vQueryArgsFor<C>>;
  /** Your work query's `returns`: a batch with an optional cursor, or idle. */
  vQueryReturns: ReturnType<typeof vBatchResultFor<B, C>>;
  /** Your worker mutation's `args`: the batch the query returned. */
  vMutationArgs: ReturnType<typeof asObjectValidator<B>>;
  /** Your worker mutation's `returns`: null, or `{ debounceMs?, cursor? }`. */
  vMutationReturns: ReturnType<typeof vWorkerResultFor<C>>;
};
export function defineBatchWorkerValidators<
  B extends Validator<any, "required", any> | PropertyValidators,
>(spec: {
  batch: B;
  cursor?: undefined;
}): {
  /** Your work query's `args`: `{ name }`. */
  vQueryArgs: typeof vCursorlessQueryArgs;
  /** Your work query's `returns`: a batch, or idle. */
  vQueryReturns: ReturnType<typeof vCursorlessBatchResultFor<B>>;
  /** Your worker mutation's `args`: the batch the query returned. */
  vMutationArgs: ReturnType<typeof asObjectValidator<B>>;
  /** Your worker mutation's `returns`: null, or `{ debounceMs? }`. */
  vMutationReturns: typeof vCursorlessWorkerResult;
};
export function defineBatchWorkerValidators(spec: {
  batch: Validator<any, "required", any> | PropertyValidators;
  cursor?: Validator<any, "required", any> | undefined;
}): Record<string, Validator<any, "required", any>> {
  const { batch, cursor } = spec;
  return cursor
    ? {
        vQueryArgs: vQueryArgsFor(cursor),
        vQueryReturns: vBatchResultFor(batch, cursor),
        vMutationArgs: asObjectValidator(batch),
        vMutationReturns: vWorkerResultFor(cursor),
      }
    : {
        vQueryArgs: vCursorlessQueryArgs,
        vQueryReturns: vCursorlessBatchResultFor(batch),
        vMutationArgs: asObjectValidator(batch),
        vMutationReturns: vCursorlessWorkerResult,
      };
}

function vQueryArgsFor<C extends Validator<any, "required", any>>(cursor: C) {
  return v.object({ name: v.string(), cursor: v.optional(cursor) });
}

const vCursorlessQueryArgs = v.object({ name: v.string() });
