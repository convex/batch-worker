import {
  createFunctionHandle,
  type DefaultFunctionArgs,
  type FunctionReference,
  type GenericActionCtx,
  type GenericDataModel,
  type GenericMutationCtx,
} from "convex/server";
import type { ComponentApi } from "../component/_generated/component.js";
import {
  type BatchQueryArgs,
  type BatchResult,
  type Config,
  type DefaultCursor,
  type WorkerResult,
} from "../component/shared.js";

export {
  defineBatchWorkerValidators,
  vBatchQueryArgs,
  vBatchResult,
  vDefaultCursor,
  vWorkerResult,
  type BatchResult,
  type BatchQueryArgs,
  type DefaultCursor,
  type WorkerResult,
} from "../component/shared.js";
export type {
  Config as WorkerConfig,
  Status as WorkerStatus,
} from "../component/shared.js";

/**
 * Register-or-refresh a worker and make sure its loop is running. Call it right
 * after inserting work. Idempotent and cheap (a no-op while the loop is
 * already running).
 *
 * You provide:
 *  - a **work query** that returns the next batch or `idle`, and
 *  - a **worker mutation** that processes a batch and owns its cleanup. It may
 *    return `{ debounceMs }` to throttle the loop.
 *
 * The work query may read an older snapshot than the worker mutation, but each
 * round sees this worker's committed writes from previous rounds. Return IDs
 * and re-fetch them when processing depends on changes by other writers;
 * otherwise, values can be passed through the batch. A write by ID does not
 * validate the query's values.
 *
 * Validate both with {@link defineBatchWorkerValidators}. The cursor type is
 * taken from the work query's `cursor` arg, and both return types are checked
 * against it.
 *
 * @example
 * ```ts
 * export const enqueue = mutation({
 *   args: { task: v.string() },
 *   handler: async (ctx, { task }) => {
 *     await ctx.db.insert("tasks", { task });
 *     await ping(ctx, components.batchWorker, {
 *       name: "tasks",
 *       workQuery: internal.tasks.getBatch,
 *       workerMutation: internal.tasks.processBatch,
 *     });
 *   },
 * });
 * ```
 */
export async function ping<
  Batch extends DefaultFunctionArgs,
  Cursor = DefaultCursor,
>(
  ctx: MutationCtx | ActionCtx,
  component: ComponentApi,
  args: {
    /** Worker name — also passed to your query as `args.name`. */
    name: string;
    /** Returns the next batch of work, or `idle`. */
    workQuery: FunctionReference<
      "query",
      "internal",
      BatchQueryArgs<Cursor>,
      BatchResult<Batch, NoInfer<Cursor>>
    >;
    /** Processes a batch returned by the work query. */
    workerMutation: FunctionReference<
      "mutation",
      "internal",
      Batch,
      WorkerResult<NoInfer<Cursor>> | void
    >;
    /** Loop configuration. */
    config?: Partial<Config>;
    /**
     * Optional deadline hint (epoch ms) by which the worker should next run.
     *
     * If the worker is sleeping and already scheduled to wake at or before
     * `runBy`, this ping writes nothing. If it's sleeping past `runBy`, a
     * small alarm runs the loop at `runBy` instead of waking it now. A fully
     * idle worker sleeps until `runBy`. A running worker gets an alarm when
     * `runBy` is sooner than its next run could be (1 second, or the larger
     * of the stored and new `config.debounceMs` if that's longer). A wait
     * your worker mutation asked for with `debounceMs` still stands, and a
     * run already due within about 250ms isn't moved. An alarm also does
     * nothing if the loop has run and gone back to sleep since its ping, so
     * work that was cancelled doesn't wake the loop again. If your work query
     * returns a `pollIntervalMs` above 1 second, a `runBy` within that
     * interval can wait for the next poll.
     *
     * Note: `runBy` is a scheduling hint and is not stored across runs — your
     * work query must still return `{ kind: "idle", timeoutMs }` for future
     * work when the loop is already running or wakes earlier. If one mutation
     * adds several deadlines but pings once, pass the earliest.
     */
    runBy?: number;
  },
): Promise<void> {
  const [workQuery, workerMutation] = await Promise.all([
    createFunctionHandle(args.workQuery),
    createFunctionHandle(args.workerMutation),
  ]);
  await ctx.runMutation(component.lib.ping, {
    name: args.name,
    workQuery,
    workerMutation,
    // Omitted, not `{}`: a ping without config keeps the stored one.
    ...(args.config !== undefined ? { config: args.config } : {}),
    ...(args.runBy !== undefined ? { runBy: args.runBy } : {}),
  });
}

type MutationCtx = Pick<
  GenericMutationCtx<GenericDataModel>,
  "runQuery" | "runMutation"
>;
type ActionCtx = Pick<
  GenericActionCtx<GenericDataModel>,
  "runQuery" | "runMutation" | "runAction"
>;
