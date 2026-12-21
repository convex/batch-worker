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
  // For the `runBy` test: future-scheduled items with a `dueAt` timestamp.
  timers: defineTable({ label: v.string(), dueAt: v.number() }).index("dueAt", [
    "dueAt",
  ]),
  fired: defineTable({ label: v.string(), at: v.number() }),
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
const TIMER_WORKER = "timers";
let timerQueryCalls = 0;

const getDueTimers = app.internalQuery({
  args: vBatchQueryArgs,
  returns: vBatchResult(v.object({ ids: v.array(v.id("timers")) })),
  handler: async (ctx) => {
    timerQueryCalls++;
    const now = Date.now();
    const due = await ctx.db
      .query("timers")
      .withIndex("dueAt", (q) => q.lte("dueAt", now))
      .take(10);
    if (due.length > 0) {
      return {
        kind: "work" as const,
        batch: { ids: due.map((d) => d._id) },
      };
    }
    const next = await ctx.db.query("timers").withIndex("dueAt").first();
    return {
      kind: "idle" as const,
      cooldownMs: 0,
      ...(next ? { timeoutMs: Math.max(0, next.dueAt - now) } : {}),
    };
  },
});

const fireTimers = app.internalMutation({
  args: { ids: v.array(v.id("timers")) },
  handler: async (ctx, { ids }) => {
    for (const id of ids) {
      const row = await ctx.db.get("timers", id);
      if (!row) continue;
      await ctx.db.insert("fired", { label: row.label, at: Date.now() });
      await ctx.db.delete("timers", id);
    }
  },
});

const scheduleTimer = app.mutation({
  args: { label: v.string(), dueAt: v.number() },
  handler: async (ctx, { label, dueAt }): Promise<void> => {
    await ctx.db.insert("timers", { label, dueAt });
    await ping(ctx, app.components.batchWorker, {
      name: TIMER_WORKER,
      config: { debounceMs: 0 },
      workQuery: internal.worker.getDueTimers,
      workerMutation: internal.worker.fireTimers,
      runBy: dueAt,
    });
  },
});

const firedTimers = app.query({
  args: {},
  handler: async (ctx) =>
    (await ctx.db.query("fired").take(100)).map(({ label, at }) => ({
      label,
      at,
    })),
});
const SCRIPTED_WORKER = "scripted";

// Scripted responses for testing stale-snapshot vs confirming-read divergence.
type ScriptedResponse =
  | { kind: "work"; batch: { ids: [] } }
  | {
      kind: "idle";
      cooldownMs?: number;
      pollIntervalMs?: number;
      timeoutMs?: number;
    };
let scriptedResponses: ScriptedResponse[] = [];
let scriptedCallTimes: number[] = [];

const getScriptedBatch = app.internalQuery({
  args: vBatchQueryArgs,
  returns: vBatchResult(v.object({ ids: v.array(v.id("items")) })),
  handler: async () => {
    scriptedCallTimes.push(Date.now());
    return (
      scriptedResponses.shift() ?? { kind: "idle" as const, cooldownMs: 0 }
    );
  },
});

const pingScripted = app.mutation({
  args: {},
  handler: async (ctx): Promise<void> => {
    await ping(ctx, app.components.batchWorker, {
      name: SCRIPTED_WORKER,
      config: { debounceMs: 0 },
      workQuery: internal.worker.getScriptedBatch,
      workerMutation: internal.worker.processBatch,
    });
  },
});

const scriptedStatus = app.query({
  args: {},
  handler: async (ctx) =>
    ctx.runQuery(app.components.batchWorker.lib.status, {
      name: SCRIPTED_WORKER,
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
    getScriptedBatch,
    pingScripted,
    scriptedStatus,
    getSteeredBatch,
    processSteeredBatch,
    enqueueSteered,
    steeredStatus,
    getDueTimers,
    fireTimers,
    scheduleTimer,
    firedTimers,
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

describe("Confirming read timeoutMs", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(Date.UTC(2026, 0, 1));
    scriptedResponses = [];
    scriptedCallTimes = [];
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  async function runInitialLoop(t: ReturnType<typeof createTest>) {
    await t.mutation(api.worker.pingScripted, {});
    vi.advanceTimersByTime(0);
    await t.finishInProgressScheduledFunctions();
    // convex-test can pin transaction time just ahead of the fake clock.
    // Measure the timeout from the loop's read, when it schedules the wake-up.
    const startedAt = scriptedCallTimes[0];
    expect(scriptedCallTimes).toEqual([startedAt, startedAt]);
    vi.advanceTimersByTime(startedAt - Date.now());
    return startedAt;
  }

  test("uses confirming read's timeoutMs when snapshot returned no timeout", async () => {
    const t = createTest();
    scriptedResponses = [
      // Stale snapshot missed a newly inserted future item.
      { kind: "idle", cooldownMs: 0 },
      // Confirming read sees it due in 10s.
      { kind: "idle", cooldownMs: 0, timeoutMs: 10_000 },
      // Wake-up run: nothing left.
      { kind: "idle", cooldownMs: 0 },
      { kind: "idle", cooldownMs: 0 },
    ];

    const startedAt = await runInitialLoop(t);

    // Still asleep just before 10s.
    vi.advanceTimersByTime(9_999);
    await t.finishInProgressScheduledFunctions();
    expect(scriptedCallTimes).toEqual([startedAt, startedAt]);

    // Wakes up at startedAt + 10s.
    vi.advanceTimersByTime(1);
    await t.finishInProgressScheduledFunctions();
    expect(scriptedCallTimes).toEqual([
      startedAt,
      startedAt,
      startedAt + 10_000,
      startedAt + 10_000,
    ]);
  });

  test("uses confirming read's shorter timeoutMs over a stale snapshot's", async () => {
    const t = createTest();
    scriptedResponses = [
      // Stale snapshot only saw a later item 60s out.
      { kind: "idle", cooldownMs: 0, timeoutMs: 60_000 },
      // Confirming read sees a newer item 5s out.
      { kind: "idle", cooldownMs: 0, timeoutMs: 5_000 },
      // Wake-up run: nothing left.
      { kind: "idle", cooldownMs: 0 },
      { kind: "idle", cooldownMs: 0 },
    ];

    const startedAt = await runInitialLoop(t);

    vi.advanceTimersByTime(5_000);
    await t.finishInProgressScheduledFunctions();
    expect(scriptedCallTimes).toEqual([
      startedAt,
      startedAt,
      startedAt + 5_000,
      startedAt + 5_000,
    ]);
  });

  test("goes fully idle when confirming read clears a stale snapshot's timeoutMs", async () => {
    const t = createTest();
    scriptedResponses = [
      // Stale snapshot saw an item due in 10s that was subsequently canceled.
      { kind: "idle", cooldownMs: 0, timeoutMs: 10_000 },
      // Confirming read sees nothing left.
      { kind: "idle", cooldownMs: 0 },
    ];

    const startedAt = await runInitialLoop(t);

    // Well past the stale 10s timeout: nothing wakes up.
    vi.advanceTimersByTime(60_000);
    await t.finishInProgressScheduledFunctions();
    expect(scriptedCallTimes).toEqual([startedAt, startedAt]);
  });

  test("does not inherit a stale snapshot's pollIntervalMs when confirming read omits it", async () => {
    const t = createTest();
    scriptedResponses = [
      // Stale snapshot had a large pollIntervalMs (60s).
      { kind: "idle", cooldownMs: 0, pollIntervalMs: 60_000 },
      // Confirming read omits pollIntervalMs (default 200ms) and asks to sleep 30s.
      { kind: "idle", cooldownMs: 0, timeoutMs: 30_000 },
      // Wake-up run.
      { kind: "idle", cooldownMs: 0 },
      { kind: "idle", cooldownMs: 0 },
    ];

    const startedAt = await runInitialLoop(t);

    // Because 30s > default pollIntervalMs (200ms), the worker must enter an
    // interruptible sleep (status "idle"), not stay "running" for 30s.
    const workerStatus = await t.query(api.worker.scriptedStatus, {});
    expect(workerStatus?.kind).toBe("idle");

    // Fully idle has the same status, but would miss the wake-up.
    vi.advanceTimersByTime(30_000);
    await t.finishInProgressScheduledFunctions();
    expect(scriptedCallTimes).toEqual([
      startedAt,
      startedAt,
      startedAt + 30_000,
      startedAt + 30_000,
    ]);
  });
});

/** Fired in this order, each at its deadline or a few ms after. */
function expectFired(
  fired: { label: string; at: number }[],
  expected: [string, number][],
) {
  expect(fired.map((f) => f.label)).toEqual(expected.map(([label]) => label));
  fired.forEach((f, i) => {
    expect(f.at).toBeGreaterThanOrEqual(expected[i]![1]);
    expect(f.at).toBeLessThanOrEqual(expected[i]![1] + 5);
  });
}

describe("ping with runBy", () => {
  const T0 = Date.UTC(2026, 0, 1, 0, 0, 0);

  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(T0);
    timerQueryCalls = 0;
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  test("schedules future work without waking the loop early", async () => {
    const t = createTest();
    // Schedule 60s, then 120s (no-op), then 20s (pulls wake-up earlier).
    await t.mutation(api.worker.scheduleTimer, {
      label: "mid",
      dueAt: T0 + 60_000,
    });
    await t.mutation(api.worker.scheduleTimer, {
      label: "late",
      dueAt: T0 + 120_000,
    });
    await t.mutation(api.worker.scheduleTimer, {
      label: "early",
      dueAt: T0 + 20_000,
    });

    // Not a single loop run happens before the earliest deadline at T0 + 20s.
    vi.advanceTimersByTime(19_999);
    await t.finishInProgressScheduledFunctions();
    expect(timerQueryCalls).toBe(0);
    expect(await t.query(api.worker.firedTimers, {})).toEqual([]);

    // At T0 + 20s, "early" fires and the loop sleeps until T0 + 60s.
    vi.advanceTimersByTime(1);
    await t.finishInProgressScheduledFunctions();
    vi.advanceTimersByTime(0);
    await t.finishInProgressScheduledFunctions();
    expectFired(await t.query(api.worker.firedTimers, {}), [
      ["early", T0 + 20_000],
    ]);
    // The run after a delivery: a stale read, a confirming read, then sleep.
    vi.advanceTimersByTime(5);
    await t.finishInProgressScheduledFunctions();
    const callsAfterEarly = timerQueryCalls;
    expect(callsAfterEarly).toBe(3);

    // Nothing runs while it sleeps until T0 + 60s.
    vi.advanceTimersByTime(39_985);
    await t.finishInProgressScheduledFunctions();
    expect(timerQueryCalls).toBe(callsAfterEarly);

    // At T0 + 60s, "mid" fires.
    vi.advanceTimersByTime(10);
    await t.finishInProgressScheduledFunctions();
    vi.advanceTimersByTime(0);
    await t.finishInProgressScheduledFunctions();
    expectFired(await t.query(api.worker.firedTimers, {}), [
      ["early", T0 + 20_000],
      ["mid", T0 + 60_000],
    ]);
    // The run after a delivery: a stale read, a confirming read, then sleep.
    vi.advanceTimersByTime(5);
    await t.finishInProgressScheduledFunctions();
    const callsAfterMid = timerQueryCalls;
    expect(callsAfterMid).toBe(6);

    // And again until T0 + 120s.
    vi.advanceTimersByTime(59_985);
    await t.finishInProgressScheduledFunctions();
    expect(timerQueryCalls).toBe(callsAfterMid);

    // At T0 + 120s, "late" fires.
    vi.advanceTimersByTime(10);
    await t.finishInProgressScheduledFunctions();
    vi.advanceTimersByTime(0);
    await t.finishInProgressScheduledFunctions();
    expectFired(await t.query(api.worker.firedTimers, {}), [
      ["early", T0 + 20_000],
      ["mid", T0 + 60_000],
      ["late", T0 + 120_000],
    ]);
  });

  test("cancelled timers behind a far one cost one empty run, not one each", async () => {
    const t = createTest();
    await t.mutation(api.worker.scheduleTimer, {
      label: "far",
      dueAt: T0 + 600_000,
    });
    // Five short timers, each earlier than the loop's wake-up, so each ping
    // sets an alarm. Then all five are cancelled.
    for (let i = 0; i < 5; i++) {
      await t.mutation(api.worker.scheduleTimer, {
        label: `short${i}`,
        dueAt: T0 + 5_000 + i * 1_000,
      });
    }
    await t.run(async (ctx) => {
      for (const row of await ctx.db.query("timers").take(10)) {
        if (row.label !== "far") await ctx.db.delete("timers", row._id);
      }
    });

    // The first alarm runs the loop once: a stale read and a confirming read,
    // then back to sleep until "far". The other four alarms see that the
    // loop has slept again since their pings and leave it alone.
    for (let s = 0; s < 12; s++) {
      vi.advanceTimersByTime(1_000);
      await t.finishInProgressScheduledFunctions();
      vi.advanceTimersByTime(0);
      await t.finishInProgressScheduledFunctions();
    }
    expect(timerQueryCalls).toBe(2);
    expect(await t.query(api.worker.firedTimers, {})).toEqual([]);

    // "far" still fires on time.
    vi.advanceTimersByTime(588_000);
    await t.finishInProgressScheduledFunctions();
    vi.advanceTimersByTime(0);
    await t.finishInProgressScheduledFunctions();
    expectFired(await t.query(api.worker.firedTimers, {}), [
      ["far", T0 + 600_000],
    ]);
  });
});
