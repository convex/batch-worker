/// <reference types="vite/client" />

import { v } from "convex/values";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { defineSchema, defineTable } from "convex/server";
import { defineTestApp } from "convex-test";
import componentTest from "../test.js";
import {
  defineBatchWorkerValidators,
  ping,
  vBatchQueryArgs,
  vBatchResult,
} from "./index.js";

const schema = defineSchema({
  items: defineTable({ value: v.number() }),
  // For the cursor tests: `marks` is scanned from the cursor and never
  // deleted, so only an advancing cursor keeps the loop from reprocessing.
  marks: defineTable({ seq: v.int64() }).index("seq", ["seq"]),
  // One row per batch, so a test can see how the cursor sliced the marks up.
  batches: defineTable({ seqs: v.array(v.int64()) }),
  // For the custom-cursor test: the cursor here is a string, not a timestamp.
  letters: defineTable({ letter: v.string() }).index("letter", ["letter"]),
  letterBatches: defineTable({ letters: v.array(v.string()) }),
});

const app = defineTestApp({
  schema,
  components: {
    batchWorker: componentTest,
  },
});

const WORKER = "items";
const CURSOR_WORKER = "marks";
const LETTER_WORKER = "letters";
const SLEEP_WORKER = "sleeper";

let sleepConfig: { throws: boolean; timeoutMs?: number | undefined } = {
  throws: false,
};

const getSleepBatch = app.internalQuery({
  args: vBatchQueryArgs,
  returns: vBatchResult(v.object({ ids: v.array(v.id("items")) })),
  handler: async (ctx) => {
    if (sleepConfig.throws) {
      throw new Error("work query transient failure");
    }
    const items = await ctx.db.query("items").take(5);
    if (items.length > 0) {
      return {
        kind: "work" as const,
        batch: { ids: items.map((i) => i._id) },
      };
    }
    return {
      kind: "idle" as const,
      cooldownMs: 0,
      ...(sleepConfig.timeoutMs !== undefined
        ? { timeoutMs: sleepConfig.timeoutMs }
        : {}),
    };
  },
});

const enqueueSleepItem = app.mutation({
  args: { value: v.number(), shouldPing: v.optional(v.boolean()) },
  handler: async (ctx, { value, shouldPing }): Promise<void> => {
    await ctx.db.insert("items", { value });
    if (shouldPing ?? true) {
      await ping(ctx, app.components.batchWorker, {
        name: SLEEP_WORKER,
        config: { debounceMs: 0 },
        workQuery: internal.worker.getSleepBatch,
        workerMutation: internal.worker.processBatch,
      });
    }
  },
});

const sleeperStatus = app.query({
  args: {},
  handler: async (ctx) =>
    ctx.runQuery(app.components.batchWorker.lib.status, {
      name: SLEEP_WORKER,
    }),
});

const STEER_WORKER = "steered";

// What the steered worker's query and mutation hand back to the loop.
let steer: {
  timeoutMs?: number;
  debounceMs?: number;
  cooldownMs?: number;
  pollIntervalMs?: number;
} = {};

const getSteeredBatch = app.internalQuery({
  args: vBatchQueryArgs,
  returns: vBatchResult(v.object({ ids: v.array(v.id("items")) })),
  handler: async (ctx) => {
    const items = await ctx.db.query("items").take(5);
    if (items.length === 0) {
      return {
        kind: "idle" as const,
        cooldownMs: steer.cooldownMs ?? 0,
        ...(steer.pollIntervalMs !== undefined
          ? { pollIntervalMs: steer.pollIntervalMs }
          : {}),
        ...(steer.timeoutMs !== undefined
          ? { timeoutMs: steer.timeoutMs }
          : {}),
      };
    }
    return {
      kind: "work" as const,
      batch: { ids: items.map((i) => i._id) },
    };
  },
});

const processSteeredBatch = app.internalMutation({
  args: { ids: v.array(v.id("items")) },
  handler: async (ctx, { ids }) => {
    for (const id of ids) {
      await ctx.db.delete("items", id);
    }
    return steer.debounceMs !== undefined
      ? { debounceMs: steer.debounceMs }
      : null;
  },
});

const enqueueSteered = app.mutation({
  args: { value: v.number(), debounceMs: v.optional(v.number()) },
  handler: async (ctx, { value, debounceMs }): Promise<void> => {
    await ctx.db.insert("items", { value });
    await ping(ctx, app.components.batchWorker, {
      name: STEER_WORKER,
      ...(debounceMs !== undefined ? { config: { debounceMs } } : {}),
      workQuery: internal.worker.getSteeredBatch,
      workerMutation: internal.worker.processSteeredBatch,
    });
  },
});

const steeredStatus = app.query({
  args: {},
  handler: async (ctx) =>
    ctx.runQuery(app.components.batchWorker.lib.status, {
      name: STEER_WORKER,
    }),
});

const getBatch = app.internalQuery({
  args: vBatchQueryArgs,
  returns: vBatchResult(v.object({ ids: v.array(v.id("items")) })),
  handler: async (ctx) => {
    const items = await ctx.db.query("items").take(5);
    if (items.length === 0) {
      // Cool down quickly so the test's scheduled-function drain terminates.
      return { kind: "idle" as const, cooldownMs: 100, pollIntervalMs: 10 };
    }
    return {
      kind: "work" as const,
      batch: { ids: items.map((i) => i._id) },
    };
  },
});

const processBatch = app.internalMutation({
  args: { ids: v.array(v.id("items")) },
  handler: async (ctx, { ids }) => {
    for (const id of ids) {
      await ctx.db.delete("items", id);
    }
  },
});

const enqueue = app.mutation({
  args: { value: v.number() },
  handler: async (ctx, { value }): Promise<void> => {
    await ctx.db.insert("items", { value });
    await ping(ctx, app.components.batchWorker, {
      name: WORKER,
      config: { debounceMs: 0 },
      workQuery: internal.worker.getBatch,
      workerMutation: internal.worker.processBatch,
    });
  },
});

const status = app.query({
  args: {},
  handler: async (ctx) =>
    ctx.runQuery(app.components.batchWorker.lib.status, { name: WORKER }),
});

const startWorker = app.mutation({
  args: {},
  handler: async (ctx) =>
    ctx.runMutation(app.components.batchWorker.lib.start, { name: WORKER }),
});

const stopWorker = app.mutation({
  args: {},
  handler: async (ctx) =>
    ctx.runMutation(app.components.batchWorker.lib.stop, { name: WORKER }),
});

const remaining = app.query({
  args: {},
  handler: async (ctx) => (await ctx.db.query("items").take(1000)).length,
});

// ── A worker driven purely by its cursor ───────────────────────────────────

const BATCH = 2;

const getMarks = app.internalQuery({
  args: vBatchQueryArgs,
  returns: vBatchResult({ seqs: v.array(v.int64()) }),
  handler: async (ctx, { cursor }) => {
    const marks = await ctx.db
      .query("marks")
      .withIndex("seq", (q) =>
        q.gte("seq", (cursor as bigint | undefined) ?? 0n),
      )
      .take(BATCH);
    if (marks.length === 0) {
      return { kind: "idle" as const, cooldownMs: 100, pollIntervalMs: 10 };
    }
    return {
      kind: "work" as const,
      batch: { seqs: marks.map((m) => m.seq as bigint) },
      // Nothing is deleted, so only this advancing cursor ends the drain.
      cursor: (marks.at(-1)!.seq as bigint) + 1n,
    };
  },
});

const processMarks = app.internalMutation({
  args: { seqs: v.array(v.int64()) },
  handler: async (ctx, { seqs }) => {
    await ctx.db.insert("batches", { seqs });
  },
});

// Same query, but the mutation insists the batch only got halfway.
const processMarksPartially = app.internalMutation({
  args: { seqs: v.array(v.int64()) },
  handler: async (ctx, { seqs }) => {
    await ctx.db.insert("batches", { seqs });
    return { cursor: seqs[0]! + 1n };
  },
});

const enqueueMark = app.mutation({
  args: { seq: v.int64(), partial: v.optional(v.boolean()) },
  handler: async (ctx, { seq, partial }): Promise<void> => {
    await ctx.db.insert("marks", { seq });
    await ping(ctx, app.components.batchWorker, {
      name: CURSOR_WORKER,
      config: { debounceMs: 0 },
      workQuery: internal.worker.getMarks,
      workerMutation: partial
        ? internal.worker.processMarksPartially
        : internal.worker.processMarks,
    });
  },
});

const markCursor = app.query({
  args: {},
  handler: async (ctx) =>
    ctx.runQuery(app.components.batchWorker.lib.getCursor, {
      name: CURSOR_WORKER,
    }),
});

const setMarkCursor = app.mutation({
  args: { cursor: v.optional(v.int64()) },
  handler: async (ctx, { cursor }) =>
    ctx.runMutation(app.components.batchWorker.lib.setCursor, {
      name: CURSOR_WORKER,
      cursor,
    }),
});

const batches = app.query({
  args: {},
  handler: async (ctx) =>
    (await ctx.db.query("batches").take(1000)).map((b) => b.seqs),
});

// Seeding a cursor before the worker gets to process anything: `ping` creates
// the worker, `stop` in the same mutation keeps its loop from running.
const seedMarks = app.mutation({
  args: { seqs: v.array(v.int64()), cursor: v.int64() },
  handler: async (ctx, { seqs, cursor }): Promise<void> => {
    for (const seq of seqs) {
      await ctx.db.insert("marks", { seq });
    }
    await ping(ctx, app.components.batchWorker, {
      name: CURSOR_WORKER,
      config: { debounceMs: 0 },
      workQuery: internal.worker.getMarks,
      workerMutation: internal.worker.processMarks,
    });
    await ctx.runMutation(app.components.batchWorker.lib.stop, {
      name: CURSOR_WORKER,
    });
    await ctx.runMutation(app.components.batchWorker.lib.setCursor, {
      name: CURSOR_WORKER,
      cursor,
    });
  },
});

const startMarks = app.mutation({
  args: {},
  handler: async (ctx) =>
    ctx.runMutation(app.components.batchWorker.lib.start, {
      name: CURSOR_WORKER,
    }),
});

// ── A worker whose cursor isn't a commit timestamp ──────────────────────────

const letterValidators = defineBatchWorkerValidators({
  batch: { letters: v.array(v.string()) },
  cursor: v.string(),
});

const getLetters = app.internalQuery({
  args: letterValidators.vQueryArgs,
  returns: letterValidators.vQueryReturns,
  handler: async (ctx, { cursor }) => {
    const rows = await ctx.db
      .query("letters")
      .withIndex("letter", (q) => q.gt("letter", cursor ?? ""))
      .take(BATCH);
    if (rows.length === 0) {
      return { kind: "idle" as const, cooldownMs: 100, pollIntervalMs: 10 };
    }
    return {
      kind: "work" as const,
      batch: { letters: rows.map((r) => r.letter) },
      cursor: rows.at(-1)!.letter,
    };
  },
});

const processLetters = app.internalMutation({
  args: letterValidators.vMutationArgs,
  returns: letterValidators.vMutationReturns,
  handler: async (ctx, { letters }) => {
    await ctx.db.insert("letterBatches", { letters });
    return null;
  },
});

const enqueueLetter = app.mutation({
  args: { letter: v.string() },
  handler: async (ctx, { letter }): Promise<void> => {
    await ctx.db.insert("letters", { letter });
    await ping(ctx, app.components.batchWorker, {
      name: LETTER_WORKER,
      config: { debounceMs: 0 },
      workQuery: internal.worker.getLetters,
      workerMutation: internal.worker.processLetters,
    });
  },
});

const letterCursor = app.query({
  args: {},
  handler: async (ctx) =>
    ctx.runQuery(app.components.batchWorker.lib.getCursor, {
      name: LETTER_WORKER,
    }),
});

const letterBatches = app.query({
  args: {},
  handler: async (ctx) =>
    (await ctx.db.query("letterBatches").take(1000)).map((b) => b.letters),
});

const { api, internal, createTest } = app.defineModules({
  worker: {
    getBatch,
    processBatch,
    enqueue,
    status,
    startWorker,
    stopWorker,
    remaining,
    getMarks,
    processMarks,
    processMarksPartially,
    enqueueMark,
    markCursor,
    setMarkCursor,
    batches,
    seedMarks,
    startMarks,
    getLetters,
    processLetters,
    enqueueLetter,
    letterCursor,
    letterBatches,
    getSleepBatch,
    enqueueSleepItem,
    sleeperStatus,
    getSteeredBatch,
    processSteeredBatch,
    enqueueSteered,
    steeredStatus,
  },
});

describe("Worker client", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  test("ping drives the loop and processes work", async () => {
    const t = createTest();
    await t.mutation(api.worker.enqueue, { value: 1 });
    await t.mutation(api.worker.enqueue, { value: 2 });

    expect((await t.query(api.worker.status, {}))?.kind).toBe("running");

    await t.finishAllScheduledFunctions(vi.runAllTimers);

    expect(await t.query(api.worker.remaining, {})).toBe(0);
    expect((await t.query(api.worker.status, {}))?.kind).toBe("idle");
  });

  test("stop halts the worker; start resumes it", async () => {
    const t = createTest();
    await t.mutation(api.worker.enqueue, { value: 1 });
    await t.mutation(api.worker.stopWorker, {});
    expect((await t.query(api.worker.status, {}))?.kind).toBe("stopped");

    await t.mutation(api.worker.startWorker, {});
    expect((await t.query(api.worker.status, {}))?.kind).toBe("running");
    await t.finishAllScheduledFunctions(vi.runAllTimers);
    expect(await t.query(api.worker.remaining, {})).toBe(0);
  });
});

describe("Cursor", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  test("round-trips from the query back into the next call's args", async () => {
    const t = createTest();
    for (const seq of [0n, 1n, 2n, 3n]) {
      await t.mutation(api.worker.enqueueMark, { seq });
    }
    // Nothing deletes the marks, so the query only stops handing out the same
    // batch once the cursor comes back to it as `args.cursor`.
    await t.finishAllScheduledFunctions(vi.runAllTimers);

    expect(await t.query(api.worker.batches, {})).toEqual([
      [0n, 1n],
      [2n, 3n],
    ]);
    expect(await t.query(api.worker.markCursor, {})).toBe(4n);
  });

  test("a cursor from the mutation overrides the query's", async () => {
    const t = createTest();
    for (const seq of [0n, 1n]) {
      await t.mutation(api.worker.enqueueMark, { seq, partial: true });
    }
    await t.finishAllScheduledFunctions(vi.runAllTimers);

    // The query proposed 2n each time; the mutation only claimed the first
    // mark of each batch, so the loop re-reads from there and inches forward.
    expect(await t.query(api.worker.batches, {})).toEqual([[0n, 1n], [1n]]);
    expect(await t.query(api.worker.markCursor, {})).toBe(2n);
  });

  test("setCursor overwrites it, and clears it when omitted", async () => {
    const t = createTest();
    await t.mutation(api.worker.enqueueMark, { seq: 0n });
    await t.finishAllScheduledFunctions(vi.runAllTimers);
    expect(await t.query(api.worker.markCursor, {})).toBe(1n);

    await t.mutation(api.worker.setMarkCursor, { cursor: 99n });
    expect(await t.query(api.worker.markCursor, {})).toBe(99n);

    await t.mutation(api.worker.setMarkCursor, {});
    expect(await t.query(api.worker.markCursor, {})).toBe(null);
  });

  test("can be seeded before the worker processes anything", async () => {
    const t = createTest();
    await t.mutation(api.worker.seedMarks, {
      seqs: [0n, 1n, 2n, 3n],
      cursor: 2n,
    });
    await t.finishAllScheduledFunctions(vi.runAllTimers);
    expect(await t.query(api.worker.batches, {})).toEqual([]);

    // A ping doesn't resume a stopped worker, so the cursor stays seeded.
    await t.mutation(api.worker.enqueueMark, { seq: 4n });
    await t.finishAllScheduledFunctions(vi.runAllTimers);
    expect(await t.query(api.worker.batches, {})).toEqual([]);

    // `start` is what resumes it, and the scan begins at the seeded cursor.
    await t.mutation(api.worker.startMarks, {});
    await t.finishAllScheduledFunctions(vi.runAllTimers);
    expect(await t.query(api.worker.batches, {})).toEqual([[2n, 3n], [4n]]);
  });

  test("can be a type other than a commit timestamp", async () => {
    const t = createTest();
    for (const letter of ["a", "b", "c"]) {
      await t.mutation(api.worker.enqueueLetter, { letter });
    }
    await t.finishAllScheduledFunctions(vi.runAllTimers);

    expect(await t.query(api.worker.letterBatches, {})).toEqual([
      ["a", "b"],
      ["c"],
    ]);
    expect(await t.query(api.worker.letterCursor, {})).toBe("c");
  });
});

describe("Delays and config from the app", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    steer = {};
    vi.spyOn(console, "error").mockImplementation(() => {});
  });
  afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
  });

  // With a frozen clock, convex-test can place each immediate run 1 ms ahead.
  async function settle(t: ReturnType<typeof createTest>) {
    for (let i = 0; i < 5; i++) {
      vi.advanceTimersByTime(1);
      await t.finishInProgressScheduledFunctions();
    }
  }

  test("a ping without config keeps the stored debounce", async () => {
    const t = createTest();
    await t.mutation(api.worker.enqueueSteered, { value: 1, debounceMs: 5000 });
    await t.finishAllScheduledFunctions(vi.runAllTimers);
    expect((await t.query(api.worker.steeredStatus, {}))?.kind).toBe("idle");

    // Start the debounce on a fresh millisecond after the previous commits.
    vi.advanceTimersByTime(1);
    // This ping passes no config, so the 5s debounce still applies.
    await t.mutation(api.worker.enqueueSteered, { value: 2 });
    vi.advanceTimersByTime(1000);
    await t.finishInProgressScheduledFunctions();
    expect(await t.query(api.worker.remaining, {})).toBe(1);

    vi.advanceTimersByTime(4000);
    await t.finishInProgressScheduledFunctions();
    expect(await t.query(api.worker.remaining, {})).toBe(0);
  });

  test("a ping with a shorter debounce pulls the pending run earlier", async () => {
    const t = createTest();
    await t.mutation(api.worker.enqueueSteered, { value: 1, debounceMs: 5000 });
    vi.advanceTimersByTime(1000);
    await t.finishInProgressScheduledFunctions();
    expect((await t.query(api.worker.steeredStatus, {}))?.kind).toBe("running");
    expect(await t.query(api.worker.remaining, {})).toBe(1);

    // 1s into the 5s debounce, a ping asks for 1s: run at 2s, not 5s.
    await t.mutation(api.worker.enqueueSteered, { value: 2, debounceMs: 1000 });
    vi.advanceTimersByTime(900);
    await t.finishInProgressScheduledFunctions();
    expect(await t.query(api.worker.remaining, {})).toBe(2);

    vi.advanceTimersByTime(200);
    await t.finishInProgressScheduledFunctions();
    expect(await t.query(api.worker.remaining, {})).toBe(0);
  });

  test("a ping with a longer debounce doesn't push the pending run later", async () => {
    const t = createTest();
    await t.mutation(api.worker.enqueueSteered, { value: 1, debounceMs: 1000 });
    vi.advanceTimersByTime(500);
    await t.mutation(api.worker.enqueueSteered, { value: 2, debounceMs: 5000 });
    vi.advanceTimersByTime(400);
    await t.finishInProgressScheduledFunctions();
    expect(await t.query(api.worker.remaining, {})).toBe(2);

    vi.advanceTimersByTime(200);
    await t.finishInProgressScheduledFunctions();
    expect(await t.query(api.worker.remaining, {})).toBe(0);
  });

  test("a ping with a shorter debounce cuts short a debounce the worker mutation returned", async () => {
    const t = createTest();
    steer = { debounceMs: 30000 };
    await t.mutation(api.worker.enqueueSteered, { value: 1, debounceMs: 5000 });
    vi.advanceTimersByTime(5001);
    await t.finishInProgressScheduledFunctions();
    expect(await t.query(api.worker.remaining, {})).toBe(0);

    // The same debounce again leaves the 30s wait alone.
    await t.mutation(api.worker.enqueueSteered, { value: 2, debounceMs: 5000 });
    vi.advanceTimersByTime(1000);
    await t.finishInProgressScheduledFunctions();
    expect(await t.query(api.worker.remaining, {})).toBe(1);

    // A lower one reschedules the run for its own delay.
    await t.mutation(api.worker.enqueueSteered, { value: 3, debounceMs: 1000 });
    vi.advanceTimersByTime(1001);
    await t.finishInProgressScheduledFunctions();
    expect(await t.query(api.worker.remaining, {})).toBe(0);
  });

  test("a negative debounceMs in the ping config counts as 0", async () => {
    const t = createTest();
    await t.mutation(api.worker.enqueueSteered, { value: 1, debounceMs: -5 });
    await settle(t);
    expect(await t.query(api.worker.remaining, {})).toBe(0);
  });

  test("a negative debounceMs from the worker mutation still commits the batch", async () => {
    const t = createTest();
    steer = { debounceMs: -5 };
    await t.mutation(api.worker.enqueueSteered, { value: 1 });
    await settle(t);
    expect(await t.query(api.worker.remaining, {})).toBe(0);
  });

  test("a negative pollIntervalMs keeps polling through the cooldown", async () => {
    const t = createTest();
    steer = { cooldownMs: 1000, pollIntervalMs: -5 };
    await t.mutation(api.worker.enqueueSteered, { value: 1 });
    // The batch runs, then the loop polls inside the cooldown.
    await settle(t);
    expect(await t.query(api.worker.remaining, {})).toBe(0);

    // The loop is still alive: with no cooldown it goes idle on its next run,
    // without waiting a minute for the monitor to restart it.
    steer = {};
    await settle(t);
    expect((await t.query(api.worker.steeredStatus, {}))?.kind).toBe("idle");
  });

  test("a negative idle timeoutMs runs again straight away", async () => {
    const t = createTest();
    await t.mutation(api.worker.enqueueSteered, { value: 1 });
    vi.advanceTimersByTime(1);
    await t.finishInProgressScheduledFunctions();
    expect(await t.query(api.worker.remaining, {})).toBe(0);

    // One idle reply says the next run was due 50ms ago.
    steer = { timeoutMs: -50 };
    vi.advanceTimersByTime(1);
    await t.finishInProgressScheduledFunctions();

    // The loop is still alive: with no timeout it goes idle on its next run,
    // without waiting a minute for the monitor to restart it.
    steer = {};
    await settle(t);
    expect((await t.query(api.worker.steeredStatus, {}))?.kind).toBe("idle");
  });
});

describe("Monitor recovery for sleeping workers", () => {
  const T0 = Date.UTC(2026, 0, 1, 0, 0, 0);
  const HOUR = 60 * 60 * 1000;
  const MIN = 60 * 1000;

  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(T0);
    sleepConfig = { throws: false, timeoutMs: undefined };
    vi.spyOn(console, "error").mockImplementation(() => {});
  });
  afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
  });

  // With a frozen clock, convex-test places each immediate run 1 ms ahead, so
  // step the clock to let the loop run its follow-up iterations.
  async function settle(t: ReturnType<typeof createTest>) {
    for (let i = 0; i < 5; i++) {
      vi.advanceTimersByTime(1);
      await t.finishInProgressScheduledFunctions();
    }
  }

  // Process one item, then sleep on a 1-hour timeout. Leaves the clock 5 ms
  // past the start, with the wake-up pending just under an hour out.
  async function sleepForAnHour(t: ReturnType<typeof createTest>) {
    sleepConfig = { throws: false, timeoutMs: HOUR };
    await t.mutation(api.worker.enqueueSleepItem, { value: 1 });
    await settle(t);
    expect(await t.query(api.worker.remaining, {})).toBe(0);
    expect((await t.query(api.worker.sleeperStatus, {}))?.kind).toBe("idle");
  }

  test("monitor restarts a worker whose wake-up run throws after a long sleep", async () => {
    const t = createTest();
    await sleepForAnHour(t);

    // Make the wake-up run throw, and insert an item without a ping
    // (simulating a timed item becoming due at 1 hour).
    sleepConfig = { throws: true, timeoutMs: HOUR };
    await t.mutation(api.worker.enqueueSleepItem, {
      value: 2,
      shouldPing: false,
    });

    // The monitor left over from the run fires early, 60s into the sleep.
    vi.advanceTimersByTime(2 * MIN);
    await t.finishInProgressScheduledFunctions();
    expect((await t.query(api.worker.sleeperStatus, {}))?.kind).toBe("idle");

    // Advance to the wake-up run at 1h: it throws.
    vi.advanceTimersByTime(HOUR - 2 * MIN);
    await t.finishInProgressScheduledFunctions();
    expect(await t.query(api.worker.remaining, {})).toBe(1);

    // Clear the transient error. Without any ping, the monitor at 1h + 60s
    // restarts the loop and drains the item.
    sleepConfig = { throws: false, timeoutMs: undefined };
    vi.advanceTimersByTime(MIN);
    await t.finishInProgressScheduledFunctions();
    await settle(t);
    expect(await t.query(api.worker.remaining, {})).toBe(0);
  });

  test("monitor catches a crash promptly after a ping interrupts a long sleep", async () => {
    const t = createTest();
    await sleepForAnHour(t);

    // 2 minutes into the 1-hour sleep (past the original 60s monitor, which
    // re-armed behind the wake-up), a ping wakes the worker, and that run
    // throws.
    vi.advanceTimersByTime(2 * MIN);
    await t.finishInProgressScheduledFunctions();
    sleepConfig = { throws: true, timeoutMs: undefined };
    await t.mutation(api.worker.enqueueSleepItem, { value: 2 });
    await settle(t);
    expect(await t.query(api.worker.remaining, {})).toBe(1);

    // Clear the error: the monitor was pulled back from 1h+60s to 2m+60s, so
    // it recovers in 60s rather than waiting an hour.
    sleepConfig = { throws: false, timeoutMs: undefined };
    vi.advanceTimersByTime(MIN);
    await t.finishInProgressScheduledFunctions();
    await settle(t);
    expect(await t.query(api.worker.remaining, {})).toBe(0);
  });

  test("a ping just before the wake-up keeps the worker monitored", async () => {
    const t = createTest();
    await sleepForAnHour(t);

    // 500ms before the 1h wake-up a ping arrives. The pending run is close
    // enough to keep, and the worker is marked running, so later pings no-op.
    vi.advanceTimersByTime(HOUR - 500);
    await t.finishInProgressScheduledFunctions();
    sleepConfig = { throws: true, timeoutMs: undefined };
    await t.mutation(api.worker.enqueueSleepItem, { value: 2 });
    expect((await t.query(api.worker.sleeperStatus, {}))?.kind).toBe("running");
    vi.advanceTimersByTime(500);
    await t.finishInProgressScheduledFunctions();
    expect(await t.query(api.worker.remaining, {})).toBe(1);

    // Clear the error. Without a monitor nothing would ever restart the loop:
    // the worker reads as running, so no ping can wake it.
    sleepConfig = { throws: false, timeoutMs: undefined };
    vi.advanceTimersByTime(MIN);
    await t.finishInProgressScheduledFunctions();
    await settle(t);
    expect(await t.query(api.worker.remaining, {})).toBe(0);
  });
});
