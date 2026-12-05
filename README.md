# event-dag-runner

Zero-dependency **Node.js 24** deterministic DAG workflow and event-sourced replay engine.

Supports topological wave validation, cycle detection, parallel dependency-wave execution with bounded concurrency, shared context & upstream output passing, per-node retries, and an append-only event log capable of deterministic state reconstruction and partial-failure resume.

---

## Architecture

```mermaid
flowchart TD
  A["ingest"] --> B["embed (Wave 1)"]
  A --> C["extract (Wave 1)"]
  B --> D["publish (Wave 2)"]
  C --> D
  D -. "append-only events" .-> E["Event Log<br/>run:started · wave:started · node:* · run:completed"]
  E --> R["DagRunner.replay(events) / resumeFromEvents"]
```

---

## Features

- **Zero dependencies**: Uses only Node.js 24 built-ins (`node:crypto`, `node:timers/promises`, `node:test`).
- **Topological Validation (`validate()` / `getExecutionWaves()`)**:
  - Kahn's algorithm groups independent nodes into deterministic, lexicographically sorted parallel waves.
  - Rejects self-dependencies, multi-node cycles, missing dependencies, and duplicate node IDs with `DagValidationError`.
- **Parallel Wave Execution & Bounded Concurrency**:
  - Runs independent nodes in each wave concurrently (`concurrency` configurable per runner or per run).
  - Passes `{ nodeId, inputs, context, attempt }` to each node handler.
- **Per-Node Retries & Failure Propagation**:
  - Configurable `retries` and `retryDelayMs` per node.
  - Exhausted failures halt downstream waves, record `node:skipped` + `run:failed`, and throw `DagExecutionError` carrying `.failedNodes`, `.results`, and `.events`.
- **Event-Sourced Replay & Resume**:
  - `getEvents()` returns defensive snapshots of the immutable append-only log.
  - `DagRunner.replay(events)` reconstructs execution state deterministically without re-running handlers.
  - `runner.run(ctx, { resumeFromEvents })` skips already-completed nodes and executes only remaining work.

---

## Usage

```js
import { DagRunner } from "event-dag-runner";

const runner = new DagRunner([
  {
    id: "fetch",
    retries: 2,
    run: async () => ({ items: [1, 2, 3] }),
  },
  {
    id: "sum",
    deps: ["fetch"],
    run: async ({ inputs }) =>
      inputs.fetch.items.reduce((acc, n) => acc + n, 0),
  },
  {
    id: "count",
    deps: ["fetch"],
    run: async ({ inputs }) => inputs.fetch.items.length,
  },
  {
    id: "average",
    deps: ["sum", "count"],
    run: async ({ inputs }) => inputs.sum / inputs.count,
  },
]);

const outcome = await runner.run({ requestId: "req-42" });
console.log(outcome.results.average); // 2

// Reconstruct execution state deterministically from the append-only log
const replayed = DagRunner.replay(runner.getEvents());
console.log(replayed.status); // "completed"
```

---

## Running Tests

```bash
npm test
# or directly:
node --test test/dag.test.mjs
```

---

## License

[MIT](./LICENSE)
