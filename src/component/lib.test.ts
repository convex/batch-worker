/// <reference types="vite/client" />

import { convexTest } from "convex-test";
import {
  afterEach,
  assert,
  beforeEach,
  describe,
  expect,
  test,
  vi,
} from "vitest";
import { api, internal } from "./_generated/api.js";
import schema from "./schema.js";
import { modules } from "./setup.test.js";
import type { Id } from "./_generated/dataModel.js";
import type { MutationCtx } from "./functions.js";
import {
  continueRunning,
  ensureMonitored,
  getWorker,
  getOrCreateWorkerState,
  goIdle,
  scheduleWaiting,
  start,
} from "./kick.js";
import { createMockLogger, type Logger } from "./logging.js";
import { RUNNING_THRESHOLD_MS } from "./shared.js";

// Component helpers expect `ctx.log` (injected by the function builders in
// `functions.ts`); convex-test's raw ctx has none, so add one here. Defaults to
// a silent mock logger; pass one in to assert logging side-effects.
const run = <T>(
  t: {
    run: <O>(fn: (ctx: Omit<MutationCtx, "log">) => Promise<O>) => Promise<O>;
  },
  fn: (ctx: MutationCtx) => Promise<T>,
  log: Logger = createMockLogger(),
): Promise<T> => t.run((ctx) => fn(Object.assign(ctx, { log })));

// Dummy function handles. These never get invoked in these tests because we
// don't drive the scheduler here — the loop body is exercised end-to-end by
// the example app's tests.
const QUERY = "function://dummyWorkQuery";
const MUTATION = "function://dummyWorkerMutation";

function pingArgs(overrides?: Record<string, unknown>) {
  return { name: "", workQuery: QUERY, workerMutation: MUTATION, ...overrides };
}

type T = ReturnType<typeof convexTest>;

/** The worker and its state, to check what a call wrote. */
async function docs(t: T) {
  return run(t, async (ctx) => {
    const worker = await getWorker(ctx, "");
    const state = worker && (await ctx.db.get("workerState", worker.stateId));
    return { worker, state };
  });
}

/** Pending `runBy` alarms. */
async function alarms(t: T) {
  return run(t, async (ctx) =>
    (await ctx.db.system.query("_scheduled_functions").collect()).filter(
      (f) => f.name.includes("alarm") && f.state.kind === "pending",
    ),
  );
}

/**
 * Times set inside a mutation: newer convex-test can run it a millisecond or
 * so after the fake clock.
 */
function expectNear(actual: number | undefined, expected: number) {
  expect(actual).toBeGreaterThanOrEqual(expected);
  expect(actual).toBeLessThanOrEqual(expected + 5);
}

async function runner(t: T, id: Id<"_scheduled_functions">) {
  return run(t, (ctx) => ctx.db.system.get("_scheduled_functions", id));
}

describe("worker component", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date(1765432101234));
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  test("ping creates the worker and schedules the loop", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    await run(t, async (ctx) => {
      const worker = await getWorker(ctx, "");
      assert(worker);

      expect(worker.status.kind).toBe("running");
      expect(worker.workQuery).toBe(QUERY);

      const state = await getOrCreateWorkerState(ctx, worker);
      expect(state.monitorId).toBeDefined();
      expect(state.monitorRunAtMs).toBeDefined();
      expect(state.generation).toBe(1n);
      expect(state.runnerId).toBeDefined();
    });
  });

  test("monitor is scheduled well after the loop", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    await run(t, async (ctx) => {
      const worker = await getWorker(ctx, "");
      assert(worker);
      const state = await getOrCreateWorkerState(ctx, worker);
      assert(state.monitorRunAtMs);
      // loop runs ~debounceMs out; monitor ~monitorLagMs (60s) beyond that.
      expect(state.monitorRunAtMs).toBeGreaterThan(Date.now() + 50_000);
    });
  });

  test("ping is a no-op while running", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    const before = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );
    await t.mutation(api.lib.ping, pingArgs());
    const after = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );
    expect(after!.generation).toBe(before!.generation);
    expect(after!.runnerId).toBe(before!.runnerId);
  });

  test("status reflects the run state", async () => {
    const t = convexTest(schema, modules);
    expect(await t.query(api.lib.status, { name: "" })).toBeNull();
    await t.mutation(api.lib.ping, pingArgs());
    const status = await t.query(api.lib.status, { name: "" });
    expect(status?.kind).toBe("running");
  });

  test("stop cancels the loop and goes stopped", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    await t.mutation(api.lib.stop, { name: "" });
    await run(t, async (ctx) => {
      const worker = await getWorker(ctx, "");
      assert(worker);
      expect(worker!.status.kind).toBe("stopped");

      const state = await getOrCreateWorkerState(ctx, worker);
      expect(state!.monitorId).toBeUndefined();
      expect(state!.runnerId).toBeUndefined();
    });
  });

  test("start resumes an existing worker after stop", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    await t.mutation(api.lib.stop, { name: "" });
    await t.mutation(api.lib.start, { name: "" });
    const worker = await run(t, (ctx) => getWorker(ctx, ""));
    assert(worker);
    const state = await run(t, (ctx) => getOrCreateWorkerState(ctx, worker));
    expect(worker!.status.kind).toBe("running");
    // ping (gen 1) → stop (bumps to 2, invalidating the canceled runner) →
    // start (bumps to 3).
    expect(state!.generation).toBe(3n);
  });

  test("start is a no-op for an unknown worker", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.start, { name: "ghost" });
    expect(await t.query(api.lib.status, { name: "ghost" })).toBeNull();
  });

  test("logging is captured as a side-effect", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs()); // worker is now running
    const log = createMockLogger();
    // start on an already-running worker is a no-op that logs at debug.
    await run(t, (ctx) => start(ctx, ""), log);
    expect(
      log.logs.some(
        (l) => l.level === "debug" && String(l.args[0]).includes("[start]"),
      ),
    ).toBe(true);
  });

  test("a superseded loop generation exits without changing state", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    await t.mutation(internal.loop.loop, { name: "", generation: 0n });
    const state = await run(t, async (ctx) => {
      const worker = await getWorker(ctx, "");
      assert(worker);
      return getOrCreateWorkerState(ctx, worker);
    });
    expect(state!.generation).toBe(1n);
  });

  test("ping interrupts a worker sleeping far in the future", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    // Put it to sleep well beyond RUNNING_THRESHOLD_MS (status → idle, runner
    // pending far out).
    await run(t, async (ctx) => {
      const w = await getWorker(ctx, "");
      assert(w);
      await scheduleWaiting(ctx, w, 10 * RUNNING_THRESHOLD_MS);
    });
    const worker = await run(t, (ctx) => getWorker(ctx, ""));
    assert(worker);
    expect(worker.status.kind).toBe("idle");
    const before = await run(t, (ctx) => getOrCreateWorkerState(ctx, worker));
    expect(before!.runnerId).toBeDefined();

    await t.mutation(api.lib.ping, {
      name: "",
      workQuery: "",
      workerMutation: "",
    });

    const after = await run(t, (ctx) => getOrCreateWorkerState(ctx, worker));
    const workerAfter = await run(t, (ctx) => getWorker(ctx, ""));
    expect(workerAfter!.status.kind).toBe("running");
    expect(after!.generation > before!.generation).toBe(true);
    expect(after!.runnerId).not.toBe(before!.runnerId);
  });

  test("waking from a wait refreshes the cooldown window", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    await run(t, async (ctx) => {
      const w = await getWorker(ctx, "");
      assert(w);
      await scheduleWaiting(ctx, w, 60_000);
    });
    vi.advanceTimersByTime(10_000);

    await t.mutation(api.lib.ping, pingArgs());

    // The woken run gets a full cooldown window, so a pool with no runnable
    // work (e.g. saturated) can't bounce straight back to idle on every ping.
    const state = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );
    expect(state!.lastWorkTs).toBe(Date.now());
  });

  test("continueRunning from idle refreshes the cooldown window", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    await run(t, async (ctx) => {
      const w = await getWorker(ctx, "");
      assert(w);
      await scheduleWaiting(ctx, w, 60_000);
    });
    vi.advanceTimersByTime(60_000);

    const resumedAt = await run(t, async (ctx) => {
      const w = await getWorker(ctx, "");
      assert(w);
      await continueRunning(ctx, w, 0);
      return Date.now();
    });

    const worker = await run(t, (ctx) => getWorker(ctx, ""));
    expect(worker!.status.kind).toBe("running");
    const state = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, worker!),
    );
    expect(state!.lastWorkTs).toBe(resumedAt);
  });

  test("ping is a no-op when the loop will run soon", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    // Sleep for less than RUNNING_THRESHOLD_MS — the loop is about to run, so a
    // ping shouldn't disturb it.
    await run(t, async (ctx) => {
      const w = await getWorker(ctx, "");
      assert(w);
      await scheduleWaiting(ctx, w, RUNNING_THRESHOLD_MS / 2);
    });
    const before = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );

    await t.mutation(api.lib.start, { name: "" });

    const after = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );
    expect(after!.generation).toBe(before!.generation);
    expect(after!.runnerId).toBe(before!.runnerId);
  });

  test("ping keeps a loop scheduled within the debounce window but marks it running", async () => {
    const t = convexTest(schema, modules);
    const config = { debounceMs: 20 * RUNNING_THRESHOLD_MS };
    await t.mutation(api.lib.ping, pingArgs({ config }));
    // Sleep beyond RUNNING_THRESHOLD_MS but sooner than a debounced reschedule
    // would run — canceling it would only delay the work.
    await run(t, async (ctx) => {
      const w = await getWorker(ctx, "");
      assert(w);
      await scheduleWaiting(ctx, w, 10 * RUNNING_THRESHOLD_MS);
    });
    const before = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );

    await t.mutation(api.lib.ping, pingArgs({ config }));

    const after = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );
    expect(after!.generation).toBe(before!.generation);
    expect(after!.runnerId).toBe(before!.runnerId);
    const worker = await run(t, (ctx) => getWorker(ctx, ""));
    expect(worker!.status.kind).toBe("running");
    // The kept run gets a fresh cooldown window from its scheduled time.
    expect(after!.lastWorkTs).toBe(Date.now() + 10 * RUNNING_THRESHOLD_MS);

    // Later pings now no-op on the status check alone.
    await t.mutation(api.lib.ping, pingArgs({ config }));
    const stateAfter = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );
    expect(stateAfter!.runnerId).toBe(before!.runnerId);
  });

  test("monitor restarts a dead loop and keeps watching", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    const before = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );
    await run(t, (ctx) => ctx.scheduler.cancel(before!.runnerId!));

    await t.mutation(internal.monitor.monitor, { name: "" });

    const after = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );
    const worker = await run(t, (ctx) => getWorker(ctx, ""));
    assert(worker);
    expect(after!.generation > before!.generation).toBe(true);
    expect(after!.runnerId).not.toBe(before!.runnerId);
    expect(worker!.status.kind).toBe("running");
    expect(after!.monitorId).toBeDefined();
  });

  test("monitor stops itself once the worker is idle", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    await t.mutation(api.lib.stop, { name: "" });
    await t.mutation(internal.monitor.monitor, { name: "" });
    const worker = await run(t, (ctx) => getWorker(ctx, ""));
    assert(worker);
    expect(worker.status.kind).toBe("stopped");
    const state = await run(t, (ctx) => getOrCreateWorkerState(ctx, worker));
    expect(state!.monitorId).toBeUndefined();
  });

  // A loop run the scheduler keeps retrying after system failures stays
  // "pending" at its original scheduledTime. The tests below simulate that
  // wedged state by moving the clock past the runner without executing it.
  describe("runner stuck pending in the past", () => {
    test("monitor recovers it instead of re-arming behind it", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      const before = await run(t, async (ctx) =>
        getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
      );
      vi.setSystemTime(Date.now() + 10 * 60 * 1000);

      await t.mutation(internal.monitor.monitor, { name: "" });

      const after = await run(t, async (ctx) =>
        getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
      );
      expect(after!.generation > before!.generation).toBe(true);
      expect(after!.runnerId).not.toBe(before!.runnerId);
      // The stuck runner must be canceled, which is what stops the scheduler
      // from retrying it.
      const old = await run(t, (ctx) =>
        ctx.db.system.get("_scheduled_functions", before!.runnerId!),
      );
      expect(old?.state.kind).toBe("canceled");
      // And the monitor must be re-armed in the future; scheduled in the past
      // it would fire again immediately, forever.
      expect(after!.monitorRunAtMs).toBeGreaterThan(Date.now());
    });

    test("ensureMonitored never schedules the monitor in the past", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      const staleLoopRunAt = Date.now();
      vi.setSystemTime(Date.now() + 10 * 60 * 1000);
      await run(t, async (ctx) => {
        const worker = await getWorker(ctx, "");
        assert(worker);
        await ensureMonitored(ctx, worker, staleLoopRunAt);
      });
      const state = await run(t, async (ctx) =>
        getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
      );
      expect(state!.monitorRunAtMs).toBeGreaterThan(Date.now());
    });

    test("monitor recovers it while the worker is waiting", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      // Waiting state: runner pending 5s out, status idle. The monitor is the
      // only recovery path here since pings no-op on an imminent runner.
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 5000);
      });
      const before = await run(t, async (ctx) =>
        getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
      );
      vi.setSystemTime(Date.now() + 10 * 60 * 1000);

      await t.mutation(internal.monitor.monitor, { name: "" });

      const after = await run(t, async (ctx) =>
        getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
      );
      const worker = await run(t, (ctx) => getWorker(ctx, ""));
      expect(worker!.status.kind).toBe("running");
      expect(after!.generation > before!.generation).toBe(true);
      expect(after!.runnerId).not.toBe(before!.runnerId);
      const old = await run(t, (ctx) =>
        ctx.db.system.get("_scheduled_functions", before!.runnerId!),
      );
      expect(old?.state.kind).toBe("canceled");
    });

    test("monitor leaves an on-time pending runner alone", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      const before = await run(t, async (ctx) =>
        getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
      );

      await t.mutation(internal.monitor.monitor, { name: "" });

      const after = await run(t, async (ctx) =>
        getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
      );
      expect(after!.generation).toBe(before!.generation);
      expect(after!.runnerId).toBe(before!.runnerId);
    });
  });

  test("kick recovers a worker whose scheduled functions were canceled", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs());
    const before = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );
    // Cancel both out from under the worker, as the dashboard's cancel-all
    // does. Status stays "running", so pings no-op and the monitor that would
    // recover the loop no longer exists.
    await run(t, async (ctx) => {
      await ctx.scheduler.cancel(before!.runnerId!);
      await ctx.scheduler.cancel(before!.monitorId!);
    });
    await t.mutation(api.lib.ping, pingArgs());
    const wedged = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );
    expect(wedged!.runnerId).toBe(before!.runnerId);

    await t.mutation(api.lib.kick, { name: "" });

    const after = await run(t, async (ctx) =>
      getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
    );
    const worker = await run(t, (ctx) => getWorker(ctx, ""));
    expect(worker!.status.kind).toBe("running");
    expect(after!.generation > before!.generation).toBe(true);
    expect(after!.runnerId).not.toBe(before!.runnerId);
    expect(after!.monitorId).not.toBe(before!.monitorId);
    expect(after!.monitorRunAtMs).toBeGreaterThan(Date.now());
  });

  test("independent named workers don't interfere", async () => {
    const t = convexTest(schema, modules);
    await t.mutation(api.lib.ping, pingArgs({ name: "a" }));
    await t.mutation(api.lib.ping, pingArgs({ name: "b" }));
    expect((await t.query(api.lib.status, { name: "a" }))?.kind).toBe(
      "running",
    );
    expect((await t.query(api.lib.status, { name: "b" }))?.kind).toBe(
      "running",
    );
    await t.mutation(api.lib.stop, { name: "a" });
    expect((await t.query(api.lib.status, { name: "a" }))?.kind).toBe(
      "stopped",
    );
    expect((await t.query(api.lib.status, { name: "b" }))?.kind).toBe(
      "running",
    );
  });

  describe("ping with runBy", () => {
    test("creates a new worker idle and schedules for runBy when far in the future", async () => {
      const t = convexTest(schema, modules);
      const runBy = Date.now() + 60_000;
      await t.mutation(api.lib.ping, pingArgs({ runBy }));

      const worker = await run(t, (ctx) => getWorker(ctx, ""));
      assert(worker);
      expect(worker.status.kind).toBe("idle");
      const state = await run(t, (ctx) => getOrCreateWorkerState(ctx, worker));
      assert(state.runnerId);
      const runner = await run(t, (ctx) =>
        ctx.db.system.get("_scheduled_functions", state.runnerId!),
      );
      expect(runner?.state.kind).toBe("pending");
      expect(runner?.scheduledTime).toBe(runBy);
    });

    test("is a no-op when a sleeping worker is already scheduled at or before runBy", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 60_000);
      });
      const before = await run(t, async (ctx) =>
        getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
      );

      // New work is due 5 minutes out, after the existing 60s wake-up.
      await t.mutation(
        api.lib.ping,
        pingArgs({ runBy: Date.now() + 5 * 60_000 }),
      );

      const worker = await run(t, (ctx) => getWorker(ctx, ""));
      const after = await run(t, (ctx) => getOrCreateWorkerState(ctx, worker!));
      expect(worker!.status.kind).toBe("idle");
      expect(after!.generation).toBe(before!.generation);
      expect(after!.runnerId).toBe(before!.runnerId);
    });

    test("sets an alarm for an earlier runBy without touching the sleeping loop", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 60 * 60_000);
      });
      const before = await docs(t);

      const earlier = Date.now() + 10 * 60_000;
      await t.mutation(api.lib.ping, pingArgs({ runBy: earlier }));

      // Nothing shared was written, so concurrent pings can't conflict.
      const after = await docs(t);
      expect(after.worker).toEqual(before.worker);
      expect(after.state).toEqual(before.state);
      expect((await alarms(t)).map((a) => a.scheduledTime)).toEqual([earlier]);

      // At `runBy` the alarm runs the loop in place of the hour-long sleep.
      vi.setSystemTime(earlier);
      await t.mutation(internal.loop.alarm, { name: "" });
      const fired = await docs(t);
      expect(fired.worker!.status.kind).toBe("running");
      expect(fired.state!.generation > before.state!.generation).toBe(true);
      const oldRunner = await runner(t, before.state!.runnerId!);
      expect(oldRunner?.state.kind).toBe("canceled");
      const newRunner = await runner(t, fired.state!.runnerId!);
      expect(newRunner?.state.kind).toBe("pending");
      expect(newRunner?.scheduledTime).toBe(earlier);
    });

    test("schedules directly for runBy when the worker is fully idle", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        const s = await getOrCreateWorkerState(ctx, w);
        await goIdle(ctx, w, s);
      });

      const runBy = Date.now() + 30_000;
      await t.mutation(api.lib.ping, pingArgs({ runBy }));

      const worker = await run(t, (ctx) => getWorker(ctx, ""));
      const state = await run(t, (ctx) => getOrCreateWorkerState(ctx, worker!));
      expect(worker!.status.kind).toBe("idle");
      assert(state.runnerId);
      const runner = await run(t, (ctx) =>
        ctx.db.system.get("_scheduled_functions", state.runnerId!),
      );
      expect(runner?.state.kind).toBe("pending");
      expect(runner?.scheduledTime).toBe(runBy);
    });

    test("sets an alarm when runBy is imminent or already past", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 60_000);
      });

      const imminent = Date.now() + RUNNING_THRESHOLD_MS / 2;
      await t.mutation(api.lib.ping, pingArgs({ runBy: imminent }));
      await t.mutation(api.lib.ping, pingArgs({ runBy: Date.now() - 5_000 }));

      const worker = await run(t, (ctx) => getWorker(ctx, ""));
      expect(worker!.status.kind).toBe("idle");
      // A deadline already past gets an alarm for now.
      const times = (await alarms(t))
        .map((a) => a.scheduledTime)
        .sort((a, b) => a - b);
      expect(times).toHaveLength(2);
      expectNear(times[0], Date.now());
      expect(times[1]).toBe(imminent);
    });

    test("never overshoots runBy when debounceMs is larger than the deadline", async () => {
      const t = convexTest(schema, modules);
      const config = { debounceMs: 20_000 };

      // New worker with runBy 5s out (< 20s debounceMs, > 1s threshold):
      // schedules at +5s, not +20s.
      const firstRunBy = Date.now() + 5_000;
      await t.mutation(api.lib.ping, pingArgs({ config, runBy: firstRunBy }));
      const first = await docs(t);
      expect(first.worker!.status.kind).toBe("idle");
      expect((await runner(t, first.state!.runnerId!))?.scheduledTime).toBe(
        firstRunBy,
      );

      // Imminent runBy 500ms out (< 1s threshold, < 20s debounceMs): an alarm
      // at +500ms, not a wake-up after the 20s debounce.
      const imminentRunBy = Date.now() + 500;
      await t.mutation(
        api.lib.ping,
        pingArgs({ config, runBy: imminentRunBy }),
      );
      expect((await alarms(t)).map((a) => a.scheduledTime)).toEqual([
        imminentRunBy,
      ]);
    });

    test("sets an alarm when an imminent idle runner is still later than runBy", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 500);
      });

      const earlier = Date.now() + 100;
      await t.mutation(api.lib.ping, pingArgs({ runBy: earlier }));
      expect((await alarms(t)).map((a) => a.scheduledTime)).toEqual([earlier]);
    });

    test("a running worker gets an alarm for a deadline within the running threshold", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      // Running, next run in 800ms: the loop stays running for short waits.
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await continueRunning(ctx, w, 800);
      });
      const before = await docs(t);

      await t.mutation(api.lib.ping, pingArgs({ runBy: Date.now() + 100 }));
      // Beyond the threshold, a running loop will look again before then.
      await t.mutation(api.lib.ping, pingArgs({ runBy: Date.now() + 5_000 }));
      expect((await alarms(t)).map((a) => a.scheduledTime)).toEqual([
        Date.now() + 100,
      ]);
      // The pings wrote nothing the loop writes.
      expect(await docs(t)).toEqual(before);

      vi.setSystemTime(Date.now() + 100);
      await t.mutation(internal.loop.alarm, { name: "" });
      const state = (await docs(t)).state!;
      expect((await runner(t, state.runnerId!))?.scheduledTime).toBe(
        Date.now(),
      );
    });

    test("an alarm doesn't cut short a wait the worker asked for", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      const start = Date.now();
      // The worker mutation asked for a 5s wait.
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await continueRunning(ctx, w, 5_000, { holdUntil: start + 5_000 });
      });
      // Its last second too, when the run is within the running threshold.
      vi.setSystemTime(start + 4_100);
      await t.mutation(api.lib.ping, pingArgs({ runBy: start + 4_200 }));
      expect((await alarms(t)).map((a) => a.scheduledTime)).toEqual([
        start + 4_200,
      ]);
      const before = await docs(t);
      vi.setSystemTime(start + 4_200);
      await t.mutation(internal.loop.alarm, { name: "" });
      expect(await docs(t)).toEqual(before);
    });

    test("a running worker on a long debounce still runs by runBy", async () => {
      const t = convexTest(schema, modules);
      // A plain ping wakes it with a 20s debounce: running, next run at +20s.
      await t.mutation(
        api.lib.ping,
        pingArgs({ config: { debounceMs: 20_000 } }),
      );
      const start = Date.now();
      await t.mutation(api.lib.ping, pingArgs({ runBy: start + 5_000 }));
      expect((await alarms(t)).map((a) => a.scheduledTime)).toEqual([
        start + 5_000,
      ]);
      vi.setSystemTime(start + 5_000);
      await t.mutation(internal.loop.alarm, { name: "" });
      const state = (await docs(t)).state!;
      expect((await runner(t, state.runnerId!))?.scheduledTime).toBe(
        start + 5_000,
      );
    });

    test("lowering debounceMs doesn't hide a pending wake from runBy", async () => {
      const t = convexTest(schema, modules);
      // Woken with a 20s debounce: running, next run at +20s.
      await t.mutation(
        api.lib.ping,
        pingArgs({ config: { debounceMs: 20_000 } }),
      );
      const start = Date.now();
      // Lowers it and asks for +5s in the same ping.
      await t.mutation(
        api.lib.ping,
        pingArgs({ config: { debounceMs: 0 }, runBy: start + 5_000 }),
      );
      expect((await alarms(t)).map((a) => a.scheduledTime)).toEqual([
        start + 5_000,
      ]);
    });

    test("a NaN debounce stored earlier doesn't hide a near runBy", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      await t.mutation(
        api.lib.ping,
        pingArgs({ config: { debounceMs: Number.NaN } }),
      );
      const start = Date.now();
      await t.mutation(
        api.lib.ping,
        pingArgs({ config: { debounceMs: 0 }, runBy: start + 100 }),
      );
      expect((await alarms(t)).map((a) => a.scheduledTime)).toEqual([
        start + 100,
      ]);
    });

    test("an alarm cutting a wake debounce short starts the cooldown now", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(
        api.lib.ping,
        pingArgs({ config: { debounceMs: 30_000 } }),
      );
      // Fully idle, then a plain ping wakes it with the 30s debounce.
      await run(t, async (ctx) => {
        const w = (await getWorker(ctx, ""))!;
        await goIdle(ctx, w, await getOrCreateWorkerState(ctx, w));
      });
      await t.mutation(api.lib.ping, pingArgs());
      const start = Date.now();
      expectNear((await docs(t)).state!.lastWorkTs, start + 30_000);
      await t.mutation(api.lib.ping, pingArgs({ runBy: start + 1_000 }));
      vi.setSystemTime(start + 1_000);
      await t.mutation(internal.loop.alarm, { name: "" });
      expectNear((await docs(t)).state!.lastWorkTs, start + 1_000);
    });

    test("an alarm leaves a run that's already about due alone", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      const start = Date.now();
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 5_000);
      });
      await t.mutation(api.lib.ping, pingArgs({ runBy: start + 4_900 }));
      const before = await docs(t);
      vi.setSystemTime(start + 4_900);
      await t.mutation(internal.loop.alarm, { name: "" });
      expect(await docs(t)).toEqual(before);
    });

    test("the monitor follows the loop when an alarm cuts a long sleep short", async () => {
      const t = convexTest(schema, modules);
      const start = Date.now();
      await t.mutation(
        api.lib.ping,
        pingArgs({ runBy: start + 24 * 3_600_000 }),
      );
      expect((await docs(t)).state!.monitorRunAtMs!).toBeGreaterThan(
        start + 24 * 3_600_000,
      );
      await t.mutation(api.lib.ping, pingArgs({ runBy: start + 20_000 }));
      vi.setSystemTime(start + 20_000);
      await t.mutation(internal.loop.alarm, { name: "" });
      // Trails the new run by the monitor lag, not the old 24h sleep.
      expect((await docs(t)).state!.monitorRunAtMs!).toBeLessThan(
        start + 3_600_000,
      );
    });

    test("an alarm does nothing once the loop already runs by then", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 60_000);
      });
      const runBy = Date.now() + 10_000;
      await t.mutation(api.lib.ping, pingArgs({ runBy }));
      // Something else moved the loop's run to before the deadline.
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 5_000);
      });
      const before = await docs(t);
      vi.setSystemTime(runBy);
      await t.mutation(internal.loop.alarm, { name: "" });
      expect(await docs(t)).toEqual(before);

      // A stopped worker stays stopped.
      await t.mutation(api.lib.stop, { name: "" });
      const stopped = await docs(t);
      await t.mutation(internal.loop.alarm, { name: "" });
      expect(await docs(t)).toEqual(stopped);
    });

    test("an alarm does nothing once the loop has slept again since its ping", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 60 * 60_000);
      });
      const asleep = await docs(t);
      const runBy = Date.now() + 10_000;
      await t.mutation(api.lib.ping, pingArgs({ runBy }));
      // The alarm remembers which sleep it was set against.
      const [alarm] = await alarms(t);
      expect(alarm!.args).toEqual([
        { name: "", generation: asleep.state!.generation },
      ]);

      // The loop ran (another alarm, say), found this deadline's work gone and
      // went back to its long sleep. Its confirming read covered the deadline.
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 60 * 60_000);
      });
      const before = await docs(t);
      expect(before.state!.generation).not.toBe(asleep.state!.generation);
      vi.setSystemTime(runBy);
      await t.mutation(internal.loop.alarm, alarm!.args[0]);
      expect(await docs(t)).toEqual(before);
    });

    test("an alarm set before a debounced wake still runs the loop by runBy", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(
        api.lib.ping,
        pingArgs({ config: { debounceMs: 30_000 } }),
      );
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 60 * 60_000);
      });
      const runBy = Date.now() + 10_000;
      await t.mutation(api.lib.ping, pingArgs({ runBy }));
      const [alarm] = await alarms(t);
      // A plain ping wakes the loop, but only after its 30s debounce. The
      // loop hasn't read the deadline's work yet, so the alarm still counts.
      await t.mutation(api.lib.ping, pingArgs());
      const woken = await docs(t);
      expect(woken.worker!.status.kind).toBe("running");
      vi.setSystemTime(runBy);
      await t.mutation(internal.loop.alarm, alarm!.args[0]);
      const fired = await docs(t);
      const newRunner = await runner(t, fired.state!.runnerId!);
      expect(newRunner?.state.kind).toBe("pending");
      expectNear(newRunner?.scheduledTime, runBy);
    });

    test("an alarm restarts a sleeping loop whose runner died", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 60 * 60_000);
      });
      const runBy = Date.now() + 10_000;
      await t.mutation(api.lib.ping, pingArgs({ runBy }));
      const [alarm] = await alarms(t);
      // The sleeping run is canceled from outside (the dashboard, say).
      const asleep = await docs(t);
      await run(t, (ctx) => ctx.scheduler.cancel(asleep.state!.runnerId!));

      vi.setSystemTime(runBy);
      await t.mutation(internal.loop.alarm, alarm!.args[0]);
      const fired = await docs(t);
      expect(fired.worker!.status.kind).toBe("running");
      expect(fired.state!.runnerId).not.toBe(asleep.state!.runnerId);
      const newRunner = await runner(t, fired.state!.runnerId!);
      expect(newRunner?.state.kind).toBe("pending");
      expectNear(newRunner?.scheduledTime, runBy);
    });

    test("an alarm restarting a dead loop keeps a wait the worker asked for", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      const holdUntil = Date.now() + 10_000;
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        // What the loop does when the worker mutation returns a debounce.
        await continueRunning(ctx, w, 10_000, { holdUntil });
      });
      const held = await docs(t);
      await run(t, (ctx) => ctx.scheduler.cancel(held.state!.runnerId!));

      vi.setSystemTime(Date.now() + 500);
      await t.mutation(internal.loop.alarm, { name: "" });
      const fired = await docs(t);
      expect(fired.state!.runnerId).not.toBe(held.state!.runnerId);
      expect(fired.state!.holdUntil).toBe(holdUntil);
      const newRunner = await runner(t, fired.state!.runnerId!);
      expect(newRunner?.state.kind).toBe("pending");
      expectNear(newRunner?.scheduledTime, holdUntil);
    });

    test("wakes immediately if a sleeping worker's previous runner died", async () => {
      const t = convexTest(schema, modules);
      await t.mutation(api.lib.ping, pingArgs());
      await run(t, async (ctx) => {
        const w = await getWorker(ctx, "");
        assert(w);
        await scheduleWaiting(ctx, w, 60_000);
      });
      const before = await run(t, async (ctx) =>
        getOrCreateWorkerState(ctx, (await getWorker(ctx, ""))!),
      );
      await run(t, (ctx) => ctx.scheduler.cancel(before!.runnerId!));

      await t.mutation(
        api.lib.ping,
        pingArgs({ runBy: Date.now() + 60 * 60_000 }),
      );

      const worker = await run(t, (ctx) => getWorker(ctx, ""));
      const after = await run(t, (ctx) => getOrCreateWorkerState(ctx, worker!));
      expect(worker!.status.kind).toBe("running");
      const runner = await run(t, (ctx) =>
        ctx.db.system.get("_scheduled_functions", after!.runnerId!),
      );
      expectNear(runner?.scheduledTime, Date.now());
    });

    test("rejects non-finite runBy timestamps", async () => {
      const t = convexTest(schema, modules);
      await expect(
        t.mutation(api.lib.ping, pingArgs({ runBy: Number.NaN })),
      ).rejects.toThrow(/finite timestamp/);
      await expect(
        t.mutation(api.lib.ping, pingArgs({ runBy: Number.POSITIVE_INFINITY })),
      ).rejects.toThrow(/finite timestamp/);
    });
  });
});
