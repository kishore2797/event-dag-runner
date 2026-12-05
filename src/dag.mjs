import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";

/**
 * Error thrown when a DAG definition contains cycles, missing dependencies,
 * duplicate node IDs, or invalid node definitions.
 */
export class DagValidationError extends Error {
  constructor(message, details = {}) {
    super(message);
    this.name = "DagValidationError";
    this.details = details;
  }
}

/**
 * Error thrown when DAG execution fails after exhausting node retries.
 */
export class DagExecutionError extends Error {
  constructor(message, { failedNodes = [], results = {}, events = [] } = {}) {
    super(message);
    this.name = "DagExecutionError";
    this.failedNodes = failedNodes;
    this.results = results;
    this.events = events;
  }
}

function cloneSafe(value) {
  if (value === undefined) {
    return undefined;
  }
  return structuredClone(value);
}

/**
 * Execute async tasks in bounded-concurrency batches while preserving order.
 *
 * @template T, R
 * @param {T[]} items
 * @param {number} concurrency
 * @param {(item: T) => Promise<R>} worker
 * @returns {Promise<R[]>}
 */
async function mapWithConcurrency(items, concurrency, worker) {
  const limit = Number.isFinite(concurrency) && concurrency > 0
    ? Math.floor(concurrency)
    : items.length || 1;
  const results = new Array(items.length);
  let cursor = 0;

  async function next() {
    while (cursor < items.length) {
      const idx = cursor;
      cursor += 1;
      results[idx] = await worker(items[idx]);
    }
  }

  const workers = Array.from(
    { length: Math.min(limit, items.length) },
    () => next()
  );
  await Promise.all(workers);
  return results;
}

/**
 * Deterministic DAG workflow runner with dependency-wave parallelism,
 * per-node retries, shared context passing, and append-only event replay.
 */
export class DagRunner {
  #nodes = new Map();
  #events = [];

  /**
   * @param {Array<{ id: string, deps?: string[], run: Function, retries?: number, retryDelayMs?: number }>} [nodes=[]]
   * @param {object} [options]
   * @param {number} [options.concurrency=Infinity]
   */
  constructor(nodes = [], options = {}) {
    this.concurrency = options.concurrency ?? Number.POSITIVE_INFINITY;
    if (Array.isArray(nodes) && nodes.length > 0) {
      this.addNodes(nodes);
    }
  }

  /**
   * Register a single node in the DAG.
   *
   * @param {object} node
   * @param {string} node.id
   * @param {string[]} [node.deps]
   * @param {Function} node.run
   * @param {number} [node.retries=0]
   * @param {number} [node.retryDelayMs=0]
   * @returns {DagRunner}
   */
  addNode(node) {
    if (!node || typeof node !== "object") {
      throw new DagValidationError("Node definition must be an object");
    }
    const { id, deps = [], run, retries = 0, retryDelayMs = 0 } = node;

    if (typeof id !== "string" || id.trim().length === 0) {
      throw new DagValidationError("Node id must be a non-empty string");
    }
    const cleanId = id.trim();
    if (this.#nodes.has(cleanId)) {
      throw new DagValidationError(`Duplicate node id: "${cleanId}"`, {
        nodeId: cleanId,
      });
    }
    if (!Array.isArray(deps) || deps.some((d) => typeof d !== "string" || !d.trim())) {
      throw new DagValidationError(`Invalid deps for node "${cleanId}"`, {
        nodeId: cleanId,
      });
    }
    if (typeof run !== "function") {
      throw new DagValidationError(`Node "${cleanId}" must provide a run function`, {
        nodeId: cleanId,
      });
    }
    if (!Number.isInteger(retries) || retries < 0) {
      throw new DagValidationError(`Node "${cleanId}" retries must be an integer >= 0`, {
        nodeId: cleanId,
      });
    }
    if (typeof retryDelayMs !== "number" || retryDelayMs < 0) {
      throw new DagValidationError(
        `Node "${cleanId}" retryDelayMs must be a number >= 0`,
        { nodeId: cleanId }
      );
    }

    const cleanDeps = [...new Set(deps.map((d) => d.trim()))];
    if (cleanDeps.includes(cleanId)) {
      throw new DagValidationError(`Self-dependency detected on node "${cleanId}"`, {
        cycle: [cleanId],
      });
    }

    this.#nodes.set(cleanId, {
      id: cleanId,
      deps: cleanDeps,
      run,
      retries,
      retryDelayMs,
    });
    return this;
  }

  /**
   * Register multiple nodes in the DAG.
   *
   * @param {Array<object>} nodes
   * @returns {DagRunner}
   */
  addNodes(nodes) {
    for (const node of nodes) {
      this.addNode(node);
    }
    return this;
  }

  /**
   * Validate dependencies and return deterministic topological execution waves.
   * Uses Kahn's algorithm with lexicographical sorting per wave.
   *
   * @returns {string[][]}
   */
  getExecutionWaves() {
    if (this.#nodes.size === 0) {
      return [];
    }

    const inDegree = new Map();
    const dependents = new Map();

    for (const [id] of this.#nodes) {
      inDegree.set(id, 0);
      dependents.set(id, []);
    }

    for (const [id, node] of this.#nodes) {
      for (const depId of node.deps) {
        if (!this.#nodes.has(depId)) {
          throw new DagValidationError(
            `Unknown dependency "${depId}" referenced by node "${id}"`,
            { nodeId: id, missingDependency: depId }
          );
        }
        inDegree.set(id, inDegree.get(id) + 1);
        dependents.get(depId).push(id);
      }
    }

    let currentWave = [...inDegree.entries()]
      .filter(([, deg]) => deg === 0)
      .map(([id]) => id)
      .sort();

    const waves = [];
    let visitedCount = 0;

    while (currentWave.length > 0) {
      waves.push(currentWave);
      visitedCount += currentWave.length;

      const nextWave = [];
      for (const id of currentWave) {
        for (const childId of dependents.get(id)) {
          const updated = inDegree.get(childId) - 1;
          inDegree.set(childId, updated);
          if (updated === 0) {
            nextWave.push(childId);
          }
        }
      }
      currentWave = nextWave.sort();
    }

    if (visitedCount !== this.#nodes.size) {
      const cycleNodes = [...inDegree.entries()]
        .filter(([, deg]) => deg > 0)
        .map(([id]) => id)
        .sort();
      throw new DagValidationError(
        `Cycle detected involving nodes: ${cycleNodes.join(", ")}`,
        { cycleNodes }
      );
    }

    return waves;
  }

  /**
   * Validate the DAG structure and return the execution waves.
   *
   * @returns {string[][]}
   */
  validate() {
    return this.getExecutionWaves();
  }

  #appendEvent(payload) {
    const event = Object.freeze({
      seq: this.#events.length + 1,
      timestamp: new Date().toISOString(),
      ...payload,
    });
    this.#events.push(event);
    return event;
  }

  /**
   * Return an immutable snapshot of the append-only event log.
   *
   * @returns {Array<object>}
   */
  getEvents() {
    return this.#events.map((evt) => cloneSafe(evt));
  }

  /**
   * Reconstruct deterministic DAG execution state from an append-only event log
   * without re-running node handlers.
   *
   * @param {Array<object>} events
   */
  static replay(events) {
    if (!Array.isArray(events)) {
      throw new DagValidationError("replay() expects an array of events");
    }

    const state = {
      runId: null,
      status: "idle",
      waves: [],
      results: {},
      errors: {},
      attempts: {},
      completedNodes: [],
      failedNodes: [],
      skippedNodes: [],
      timeline: [],
    };

    let lastSeq = 0;
    for (const event of events) {
      if (!event || typeof event !== "object" || typeof event.type !== "string") {
        throw new DagValidationError("Malformed event entry during replay");
      }
      if (!Number.isInteger(event.seq) || event.seq <= lastSeq) {
        throw new DagValidationError(
          `Non-monotonic event sequence ${event.seq} after ${lastSeq}`
        );
      }
      lastSeq = event.seq;
      state.timeline.push({
        seq: event.seq,
        type: event.type,
        nodeId: event.nodeId ?? null,
        wave: event.wave ?? null,
        attempt: event.attempt ?? null,
      });

      switch (event.type) {
        case "run:started":
          state.runId = event.runId ?? null;
          state.status = "running";
          state.waves = cloneSafe(event.waves ?? []);
          break;
        case "node:started":
          state.attempts[event.nodeId] = event.attempt ?? 1;
          break;
        case "node:retrying":
          state.attempts[event.nodeId] = event.attempt ?? 1;
          break;
        case "node:completed":
          state.results[event.nodeId] = cloneSafe(event.output);
          if (!state.completedNodes.includes(event.nodeId)) {
            state.completedNodes.push(event.nodeId);
          }
          delete state.errors[event.nodeId];
          break;
        case "node:failed":
          state.errors[event.nodeId] = event.error;
          if (!state.failedNodes.includes(event.nodeId)) {
            state.failedNodes.push(event.nodeId);
          }
          break;
        case "node:skipped":
          if (!state.skippedNodes.includes(event.nodeId)) {
            state.skippedNodes.push(event.nodeId);
          }
          break;
        case "run:completed":
          state.status = "completed";
          break;
        case "run:failed":
          state.status = "failed";
          break;
        default:
          break;
      }
    }

    return state;
  }

  /**
   * Instance convenience wrapper for `DagRunner.replay(events)`.
   * Defaults to replaying this runner's recorded event log when omitted.
   *
   * @param {Array<object>} [events]
   */
  replay(events = this.#events) {
    return DagRunner.replay(events);
  }

  /**
   * Execute the DAG in deterministic topological waves, running independent
   * nodes in each wave concurrently and recording an append-only event log.
   *
   * @param {Record<string, unknown>} [initialContext={}]
   * @param {object} [options]
   * @param {string} [options.runId]
   * @param {number} [options.concurrency]
   * @param {Array<object>} [options.resumeFromEvents]
   * @returns {Promise<{ runId: string, status: "completed", waves: string[][], results: Record<string, unknown>, context: Record<string, unknown>, events: Array<object> }>}
   */
  async run(initialContext = {}, options = {}) {
    const waves = this.validate();
    const runId = options.runId ?? randomUUID();
    const concurrency = options.concurrency ?? this.concurrency;
    const context = cloneSafe(initialContext) ?? {};

    const priorState = options.resumeFromEvents
      ? DagRunner.replay(options.resumeFromEvents)
      : null;

    const results = priorState ? cloneSafe(priorState.results) : {};
    const completedSet = new Set(priorState ? priorState.completedNodes : []);

    this.#appendEvent({
      runId,
      type: "run:started",
      waves,
      resumedFromRunId: priorState?.runId ?? null,
    });

    const failedNodes = [];

    for (let waveIdx = 0; waveIdx < waves.length; waveIdx += 1) {
      const waveNodes = waves[waveIdx];

      if (failedNodes.length > 0) {
        for (const nodeId of waveNodes) {
          this.#appendEvent({
            runId,
            type: "node:skipped",
            wave: waveIdx,
            nodeId,
            reason: `Upstream failure in ${failedNodes.join(", ")}`,
          });
        }
        continue;
      }

      this.#appendEvent({
        runId,
        type: "wave:started",
        wave: waveIdx,
        nodes: [...waveNodes],
      });

      await mapWithConcurrency(waveNodes, concurrency, async (nodeId) => {
        if (completedSet.has(nodeId)) {
          this.#appendEvent({
            runId,
            type: "node:completed",
            wave: waveIdx,
            nodeId,
            attempt: 0,
            durationMs: 0,
            reusedFromReplay: true,
            output: cloneSafe(results[nodeId]),
          });
          return;
        }

        const node = this.#nodes.get(nodeId);
        const inputs = {};
        for (const depId of node.deps) {
          inputs[depId] = cloneSafe(results[depId]);
        }

        const maxAttempts = node.retries + 1;
        let lastError = null;

        for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
          const startedAt = performance.now();
          this.#appendEvent({
            runId,
            type: "node:started",
            wave: waveIdx,
            nodeId,
            attempt,
          });

          try {
            const output = await node.run({
              nodeId,
              inputs,
              context,
              attempt,
            });
            const durationMs = Number((performance.now() - startedAt).toFixed(3));
            results[nodeId] = cloneSafe(output);
            completedSet.add(nodeId);
            this.#appendEvent({
              runId,
              type: "node:completed",
              wave: waveIdx,
              nodeId,
              attempt,
              durationMs,
              output: cloneSafe(output),
            });
            return;
          } catch (err) {
            lastError = err instanceof Error ? err : new Error(String(err));
            const durationMs = Number((performance.now() - startedAt).toFixed(3));

            if (attempt < maxAttempts) {
              this.#appendEvent({
                runId,
                type: "node:retrying",
                wave: waveIdx,
                nodeId,
                attempt,
                durationMs,
                error: lastError.message,
              });
              if (node.retryDelayMs > 0) {
                await delay(node.retryDelayMs);
              }
            } else {
              this.#appendEvent({
                runId,
                type: "node:failed",
                wave: waveIdx,
                nodeId,
                attempt,
                durationMs,
                error: lastError.message,
              });
              failedNodes.push({
                nodeId,
                attempt,
                error: lastError.message,
              });
            }
          }
        }
      });

      this.#appendEvent({
        runId,
        type: "wave:completed",
        wave: waveIdx,
        nodes: [...waveNodes],
      });
    }

    if (failedNodes.length > 0) {
      this.#appendEvent({
        runId,
        type: "run:failed",
        failedNodes: failedNodes.map((f) => f.nodeId),
      });
      throw new DagExecutionError(
        `DAG execution failed at node(s): ${failedNodes.map((f) => f.nodeId).join(", ")}`,
        {
          failedNodes,
          results: cloneSafe(results),
          events: this.getEvents(),
        }
      );
    }

    this.#appendEvent({
      runId,
      type: "run:completed",
      completedCount: completedSet.size,
    });

    return {
      runId,
      status: "completed",
      waves,
      results: cloneSafe(results),
      context,
      events: this.getEvents(),
    };
  }
}
