import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { initConvexTest } from "./setup.test";
import { api, internal } from "./_generated/api";

describe("example worker", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  test("processes a single event", async () => {
    const t = initConvexTest();
    await t.mutation(api.example.addEvent, { value: 5 });

    // Run the debounced loop (and everything it schedules) to completion.
    await t.finishAllScheduledFunctions(vi.runAllTimers);

    const totals = await t.query(api.example.getTotals, {});
    expect(totals).toEqual({ total: 5, count: 1, pending: 0 });
  });

  test("re-fetches changed events and skips deleted or already processed candidates", async () => {
    const t = initConvexTest();
    const ids = await t.run(async (ctx) => {
      const first = await ctx.db.insert("events", {
        value: 1,
      });
      const second = await ctx.db.insert("events", {
        value: 2,
      });
      return [first, second];
    });
    const batch = await t.query(internal.example.getBatch, { name: "events" });
    if (!batch.batch) throw new Error("Expected work");
    // Explicitly create the gap between the query and mutation snapshots.
    await t.run(async (ctx) => {
      await ctx.db.patch("events", ids[0], { value: 10 });
      await ctx.db.delete("events", ids[1]);
    });
    await t.mutation(internal.example.processBatch, batch.batch);
    await t.mutation(internal.example.processBatch, batch.batch);
    expect(await t.query(api.example.getTotals, {})).toEqual({
      total: 10,
      count: 1,
      pending: 0,
    });
  });

  test("batches many events across iterations", async () => {
    const t = initConvexTest();
    // 25 events => 3 batches of 10/10/5.
    let expected = 0;
    for (let i = 1; i <= 25; i++) {
      expected += i;
      await t.mutation(api.example.addEvent, { value: i });
    }

    await t.finishAllScheduledFunctions(vi.runAllTimers);

    const totals = await t.query(api.example.getTotals, {});
    expect(totals).toEqual({ total: expected, count: 25, pending: 0 });
  });

  test("worker goes idle after draining the queue", async () => {
    const t = initConvexTest();
    await t.mutation(api.example.addEvent, { value: 1 });
    await t.finishAllScheduledFunctions(vi.runAllTimers);

    const status = await t.query(api.example.workerStatus, {});
    expect(status?.kind).toBe("idle");

    const totals = await t.query(api.example.getTotals, {});
    expect(totals.count).toBe(1);
  });

  test("re-runs when work is added after going idle", async () => {
    const t = initConvexTest();
    await t.mutation(api.example.addEvent, { value: 10 });
    await t.finishAllScheduledFunctions(vi.runAllTimers);
    expect((await t.query(api.example.getTotals, {})).total).toBe(10);

    // Now idle; add more and confirm it kicks again.
    await t.mutation(api.example.addEvent, { value: 7 });
    await t.finishAllScheduledFunctions(vi.runAllTimers);
    expect(await t.query(api.example.getTotals, {})).toEqual({
      total: 17,
      count: 2,
      pending: 0,
    });
  });

  test("drains a burst inserted by one transaction across batches", async () => {
    const t = initConvexTest();
    // BATCH_SIZE (10) splits these 25 events across several batches.
    await t.run(async (ctx) => {
      for (let i = 0; i < 25; i++) {
        await ctx.db.insert("events", { value: 2 });
      }
    });
    // addEvent both inserts and pings, so this also wakes the loop.
    await t.mutation(api.example.addEvent, { value: 5 });
    await t.finishAllScheduledFunctions(vi.runAllTimers);

    expect(await t.query(api.example.getTotals, {})).toEqual({
      total: 55,
      count: 26,
      pending: 0,
    });
  });
});
