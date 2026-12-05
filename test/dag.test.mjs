import test from "node:test";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";

import {
  DagExecutionError,
  DagRunner,
  DagValidationError,
} from "../src/dag.mjs";

test("diamond DAG executes dependency waves in parallel and passes upstream inputs and shared context", async () => {
  let activeInWave1 = 0;
  let peakInWave1 = 0;

  const runner = new DagRunner([
    {
      id: "ingest",
      run: async ({ context }) => {
        context.trace = ["ingest"];
        return { rows: 10 };
      },
    },
    {
      id: "embed",
      deps: ["ingest"],
      run: async ({ inputs, context }) => {
        activeInWave1 += 1;
        peakInWave1 = Math.max(peakInWave1, activeInWave1);
        await delay(25);
        activeInWave1 -= 1;
        context.trace.push("embed");
        return { vectors: inputs.ingest.rows * 2 };
      },
    },
    {
      id: "extract",
      deps: ["ingest"],
      run: async ({ inputs, context }) => {
        activeInWave1 += 1;
        peakInWave1 = Math.max(peakInWave1, activeInWave1);
        await delay(25);
        activeInWave1 -= 1;
        context.trace.push("extract");
        return { entities: inputs.ingest.rows + 5 };
      },
    },
    {
      id: "publish",
      deps: ["embed", "extract"],
      run: async ({ inputs, context }) => {
        context.trace.push("publish");
        return {
          total: inputs.embed.vectors + inputs.extract.entities,
        };
      },
    },
  ]);

  assert.deepEqual(runner.getExecutionWaves(), [
    ["ingest"],
    ["embed", "extract"],
    ["publish"],
  ]);

  const outcome = await runner.run({ env: "test" }, { runId: "diamond-1" });

  assert.equal(outcome.status, "completed");
  assert.equal(outcome.runId, "diamond-1");
  assert.equal(peakInWave1, 2);
  assert.deepEqual(outcome.results.publish, { total: 35 });
  assert.equal(outcome.context.env, "test");
  assert.equal(outcome.context.trace[0], "ingest");
  assert.equal(outcome.context.trace[3], "publish");

  const replayed = DagRunner.replay(runner.getEvents());
  assert.equal(replayed.status, "completed");
  assert.deepEqual(replayed.results, outcome.results);
  assert.deepEqual(replayed.completedNodes, [
    "ingest",
    "embed",
    "extract",
    "publish",
  ]);
});

test("validate() rejects cycles, self-dependencies, missing dependencies, and duplicate IDs", () => {
  assert.throws(
    () =>
      new DagRunner([
        { id: "a", deps: ["a"], run: () => {} },
      ]),
    (err) => err instanceof DagValidationError && /Self-dependency/.test(err.message)
  );

  assert.throws(
    () =>
      new DagRunner([
        { id: "a", run: () => {} },
        { id: "a", run: () => {} },
      ]),
    (err) => err instanceof DagValidationError && /Duplicate node id/.test(err.message)
  );

  const cycleRunner = new DagRunner([
    { id: "a", deps: ["c"], run: () => {} },
    { id: "b", deps: ["a"], run: () => {} },
    { id: "c", deps: ["b"], run: () => {} },
  ]);
  assert.throws(
    () => cycleRunner.validate(),
    (err) => err instanceof DagValidationError && /Cycle detected/.test(err.message)
  );

  const missingDepRunner = new DagRunner([
    { id: "b", deps: ["missing"], run: () => {} },
  ]);
  assert.throws(
    () => missingDepRunner.validate(),
    (err) => err instanceof DagValidationError && /Unknown dependency/.test(err.message)
  );
});

test("per-node retry recovery succeeds on flaky node and records retry events", async () => {
  let attempts = 0;

  const runner = new DagRunner([
    {
      id: "flaky-fetch",
      retries: 2,
      retryDelayMs: 5,
      run: async ({ attempt }) => {
        attempts = attempt;
        if (attempt < 3) {
          throw new Error(`transient fault #${attempt}`);
        }
        return { recoveredAtAttempt: attempt };
      },
    },
    {
      id: "downstream",
      deps: ["flaky-fetch"],
      run: async ({ inputs }) => inputs["flaky-fetch"].recoveredAtAttempt * 10,
    },
  ]);

  const outcome = await runner.run();
  assert.equal(attempts, 3);
  assert.equal(outcome.results.downstream, 30);

  const retryEvents = outcome.events.filter((e) => e.type === "node:retrying");
  assert.equal(retryEvents.length, 2);
  assert.equal(retryEvents[0].attempt, 1);
  assert.equal(retryEvents[1].attempt, 2);

  const replayed = runner.replay();
  assert.equal(replayed.attempts["flaky-fetch"], 3);
  assert.equal(replayed.results.downstream, 30);
});

test("failure propagation skips downstream waves, throws DagExecutionError, and supports event-sourced resume", async () => {
  let stepACalls = 0;
  let shouldFailStepB = true;

  const makeNodes = () => [
    {
      id: "step-a",
      run: async () => {
        stepACalls += 1;
        return { token: "abc" };
      },
    },
    {
      id: "step-b",
      deps: ["step-a"],
      retries: 1,
      run: async ({ inputs }) => {
        if (shouldFailStepB) {
          throw new Error("downstream service unavailable");
        }
        return { verified: inputs["step-a"].token };
      },
    },
    {
      id: "step-c",
      deps: ["step-b"],
      run: async ({ inputs }) => ({ done: inputs["step-b"].verified }),
    },
  ];

  const firstRunner = new DagRunner(makeNodes());
  let capturedError = null;

  try {
    await firstRunner.run({}, { runId: "run-fail-1" });
    assert.fail("Expected DagExecutionError");
  } catch (err) {
    capturedError = err;
  }

  assert.ok(capturedError instanceof DagExecutionError);
  assert.equal(capturedError.failedNodes[0].nodeId, "step-b");
  assert.equal(stepACalls, 1);

  const failedReplay = DagRunner.replay(firstRunner.getEvents());
  assert.equal(failedReplay.status, "failed");
  assert.deepEqual(failedReplay.completedNodes, ["step-a"]);
  assert.deepEqual(failedReplay.failedNodes, ["step-b"]);
  assert.deepEqual(failedReplay.skippedNodes, ["step-c"]);

  // Verify getEvents() returns defensive copies
  const snapshot = firstRunner.getEvents();
  snapshot[0].type = "tampered";
  assert.equal(firstRunner.getEvents()[0].type, "run:started");

  // Resume from failed event log: step-a must NOT re-execute
  shouldFailStepB = false;
  const resumeRunner = new DagRunner(makeNodes());
  const resumed = await resumeRunner.run(
    {},
    { runId: "run-resume-2", resumeFromEvents: firstRunner.getEvents() }
  );

  assert.equal(stepACalls, 1);
  assert.deepEqual(resumed.results["step-c"], { done: "abc" });
  assert.equal(DagRunner.replay(resumed.events).status, "completed");
});

test("replay validates sequence integrity and concurrency option limits parallel wave width", async () => {
  assert.throws(
    () =>
      DagRunner.replay([
        { seq: 2, type: "run:started" },
        { seq: 2, type: "run:completed" },
      ]),
    /Non-monotonic event sequence/
  );

  let active = 0;
  let peak = 0;
  const runner = new DagRunner(
    ["n1", "n2", "n3"].map((id) => ({
      id,
      run: async () => {
        active += 1;
        peak = Math.max(peak, active);
        await delay(10);
        active -= 1;
        return id;
      },
    })),
    { concurrency: 1 }
  );

  const outcome = await runner.run();
  assert.equal(peak, 1);
  assert.equal(outcome.status, "completed");
});
