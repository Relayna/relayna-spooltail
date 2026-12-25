import {
  checkEvent,
  isTerminal,
  positive,
  type Position,
  type TaskEvent,
  type TaskRecord,
} from "./replay.js";
import { frames, Disconnected } from "./sse.js";
export {
  replay,
  isTerminal,
  type Position,
  type TaskEvent,
  type TaskRecord,
  type TraceRecord,
} from "./replay.js";

export interface Lease<E extends TaskEvent = TaskEvent> {
  topic: string;
  group: string;
  record: TaskRecord<E>;
  generation: number;
  lease_until_ms: number;
  partition?: number;
  deferrals: number;
}

export type Settlement =
  | { action: "ack" }
  | { action: "defer" | "renew"; delay_ms: number }
  | { action: "retry"; delay_ms?: number }
  | { action: "dead-letter"; reason?: string };

export interface ReadOptions {
  after?: string;
  signal?: AbortSignal;
}
export interface WatchOptions extends ReadOptions {
  retries?: number;
  retryMs?: number;
}
export interface ClientOptions {
  token?: string;
  fetch?: typeof fetch;
}

export class SpooltailError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly earliestEventId?: string | null,
  ) {
    super(message);
    this.name = "SpooltailError";
  }
}

function failure(status: number, body: any) {
  return new SpooltailError(
    status,
    body?.code ?? "http_error",
    body?.error ?? `HTTP ${status}`,
    body?.earliest_event_id,
  );
}

function path(...parts: string[]) {
  return parts
    .map((part) => {
      if (typeof part !== "string" || !part || part === "." || part === "..") {
        throw new TypeError("Invalid broker path segment");
      }
      return encodeURIComponent(part);
    })
    .join("/");
}

// Match the durable Python task definition before committing a submission.
function taskName(value: string) {
  if (typeof value !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/.test(value))
    throw new TypeError("Invalid durable task name or version");
  return value;
}

function cursor(after?: string) {
  return after === undefined ? "" : "?" + new URLSearchParams({ after });
}

function delay(ms: number, signal?: AbortSignal) {
  return new Promise<void>((resolve, reject) => {
    signal?.throwIfAborted();
    const abort = () => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", abort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", abort, { once: true });
  });
}

function leaseId(lease: Lease) {
  return { offset: positive(lease.record.offset), generation: positive(lease.generation) };
}

export class SpooltailClient {
  readonly #base: string;
  readonly #send: typeof fetch;
  readonly #token?: string;

  constructor(base: string | URL, { token, fetch: send = globalThis.fetch }: ClientOptions = {}) {
    const url = new URL(base);
    if (
      !["http:", "https:"].includes(url.protocol) ||
      url.username ||
      url.password ||
      url.search ||
      url.hash
    ) {
      throw new TypeError("Expected an HTTP(S) broker URL without credentials, query or fragment");
    }
    if (
      token !== undefined &&
      (!/^[!-~]{32,256}$/.test(token) ||
        (url.protocol !== "https:" &&
          !/^(localhost|127\.\d+\.\d+\.\d+|\[::1\])$/.test(url.hostname)))
    ) {
      throw new TypeError("Use a valid operator token over HTTPS or loopback");
    }
    this.#base = url.href.replace(/\/+$/, "");
    this.#token = token;
    this.#send = send;
  }

  async #request(route: string, signal?: AbortSignal, body?: unknown, stream = false) {
    signal?.throwIfAborted();
    const headers = new Headers({ Accept: stream ? "text/event-stream" : "application/json" });
    if (this.#token) headers.set("Authorization", "Bearer " + this.#token);
    if (body !== undefined) headers.set("Content-Type", "application/json");
    const send = this.#send;
    const response = await send(this.#base + "/" + route, {
      headers,
      signal,
      redirect: "error",
      cache: "no-store",
      method: body === undefined ? "GET" : "POST",
      body:
        body === undefined
          ? undefined
          : JSON.stringify(body, (_key, value) => {
              if (typeof value === "number" && !Number.isFinite(value))
                throw new TypeError("Expected finite JSON numbers");
              return value;
            }),
    }).catch((error) => {
      if (error instanceof TypeError && !signal?.aborted)
        throw new Disconnected(error.message, { cause: error });
      throw error;
    });
    if (!response.ok) throw failure(response.status, await response.json().catch(() => null));
    return response;
  }

  async #write(route: string, body: unknown, signal?: AbortSignal): Promise<Position> {
    const data = await (await this.#request(route, signal, body)).json();
    positive(data.offset);
    return data;
  }

  publish(topic: string, event: TaskEvent, signal?: AbortSignal) {
    checkEvent(event);
    return this.#write(path("topics", topic, "records"), event, signal);
  }

  submit(service: string, taskId: string, version: string, request: unknown, signal?: AbortSignal) {
    if (request === undefined) throw new TypeError("A task request is required");
    return this.publish(
      taskName(service) + ".tasks",
      { task_id: taskId, event_id: "submit", version: taskName(version), request },
      signal,
    );
  }

  decide(
    service: string,
    taskId: string,
    eventId: string,
    questionId: string,
    approved: boolean,
    signal?: AbortSignal,
  ) {
    if (typeof questionId !== "string" || !questionId)
      throw new TypeError("A question ID is required");
    if (typeof approved !== "boolean") throw new TypeError("A boolean decision is required");
    return this.publish(
      taskName(service) + ".feedback",
      {
        task_id: taskId,
        event_id: eventId,
        payload: {
          action: "approve",
          interaction_id: eventId,
          question_id: questionId,
          expected_revision: 0,
          input: { approved },
        },
      },
      signal,
    );
  }

  callback(
    service: string,
    taskId: string,
    eventId: string,
    name: string,
    input: unknown,
    signal?: AbortSignal,
  ) {
    if (input === undefined) throw new TypeError("A callback value is required");
    return this.publish(
      taskName(service) + ".feedback",
      {
        task_id: taskId,
        event_id: eventId,
        payload: { action: "callback", name: taskName(name), input },
      },
      signal,
    );
  }

  cancel(service: string, taskId: string, signal?: AbortSignal) {
    return this.#write(
      path("topics", taskName(service) + ".tasks", "tasks", taskId, "cancel"),
      { status_topic: service + ".status", cancel_topic: service + ".cancel" },
      signal,
    );
  }

  async latest<E extends TaskEvent = TaskEvent>(
    topic: string,
    task: string,
    signal?: AbortSignal,
  ): Promise<TaskRecord<E> | null> {
    try {
      const response = await this.#request(path("topics", topic, "tasks", task, "latest"), signal);
      const row = await response.json();
      checkEvent(row.event, task);
      positive(row.offset);
      return row;
    } catch (error) {
      if (error instanceof SpooltailError && error.status === 404 && error.code === "not_found")
        return null;
      throw error;
    }
  }

  async history<E extends TaskEvent = TaskEvent>(
    topic: string,
    task: string,
    { after, signal }: ReadOptions = {},
  ): Promise<TaskRecord<E>[]> {
    const route = path("topics", topic, "tasks", task, "history") + cursor(after);
    const rows = await (await this.#request(route, signal)).json();
    if (!Array.isArray(rows)) throw new TypeError("Invalid broker history");
    let last = 0;
    for (const row of rows) {
      checkEvent(row.event, task);
      if (positive(row.offset) <= last || row.event.event_id === after)
        throw new Error("Invalid history order");
      last = row.offset;
    }
    return rows;
  }

  async *records<E extends TaskEvent = TaskEvent>(
    topic: string,
    task: string,
    { after, signal }: ReadOptions = {},
  ) {
    let last = 0;
    while (true) {
      const rows = await this.history<E>(topic, task, { after, signal });
      if (!rows.length) return;
      for (const row of rows) {
        signal?.throwIfAborted();
        if (row.offset <= last) throw new Error("History did not advance");
        last = row.offset;
        after = row.event.event_id;
        yield row;
      }
    }
  }

  /** Resume exclusively after an event ID. Reconnect only for transport failures. */
  async *watch<E extends TaskEvent = TaskEvent>(
    topic: string,
    task: string,
    { after, signal, retries = 5, retryMs = 250 }: WatchOptions = {},
  ): AsyncGenerator<E> {
    const route = path("topics", topic, "tasks", task, "events");
    if (!Number.isSafeInteger(retries) || retries < 0 || !Number.isFinite(retryMs) || retryMs < 0) {
      throw new RangeError("Invalid reconnect settings");
    }
    let failures = 0;
    while (true) {
      signal?.throwIfAborted();
      try {
        if (after !== undefined) {
          const current = await this.latest(topic, task, signal);
          if (current?.event.event_id === after && isTerminal(current.event)) return;
        }
        const response = await this.#request(route + cursor(after), signal, undefined, true);
        if (
          !response.body ||
          response.headers.get("content-type")?.split(";")[0] !== "text/event-stream"
        ) {
          await response.body?.cancel();
          throw new Error("Expected an event stream");
        }
        for await (const { kind, data } of frames(response.body)) {
          signal?.throwIfAborted();
          if (kind === "ready") continue;
          if (kind === "gap" || kind === "error")
            throw failure(kind === "gap" ? 410 : response.status, data);
          if (kind !== "status") throw new Error("Unknown SSE event");
          checkEvent(data, task);
          if (data.event_id === after) throw new Error("Duplicate SSE cursor");
          const terminal = isTerminal(data);
          after = data.event_id;
          failures = 0;
          yield data;
          if (terminal) return;
        }
        throw new Disconnected("Event stream disconnected");
      } catch (error) {
        signal?.throwIfAborted();
        if (!(error instanceof Disconnected) || failures >= retries) throw error;
        await delay(Math.min(10000, retryMs * 2 ** failures++), signal);
      }
    }
  }

  /** Read one item from a manual group. This can initialize its checkpoint. */
  async next<E extends TaskEvent = TaskEvent>(
    topic: string,
    group: string,
    signal?: AbortSignal,
  ): Promise<TaskRecord<E> | null> {
    const response = await this.#request(path("topics", topic, "streams", group, "next"), signal);
    const row = await response.json();
    if (row === null) return null;
    checkEvent(row.event);
    positive(row.offset);
    return row;
  }

  async commit(topic: string, group: string, offset: number, signal?: AbortSignal): Promise<void> {
    const response = await this.#request(
      path("topics", topic, "streams", group, "commit"),
      signal,
      { offset: positive(offset) },
    );
    if (!(await response.json()).ok) throw new Error("Missing commit receipt");
  }

  async claim<E extends TaskEvent = TaskEvent>(
    topic: string,
    group: string,
    {
      leaseMs = 30000,
      waitMs = 0,
      partition,
      signal,
    }: {
      leaseMs?: number;
      waitMs?: number;
      partition?: number;
      signal?: AbortSignal;
    } = {},
  ): Promise<Lease<E> | null> {
    const response = await this.#request(path("topics", topic, "work", group, "claim"), signal, {
      lease_ms: leaseMs,
      wait_ms: waitMs,
      partition,
    });
    const data = await response.json();
    if (data === null) return null;
    checkEvent(data.record.event);
    leaseId(data);
    return { ...data, topic, group };
  }

  async settle(lease: Lease, action: Settlement, signal?: AbortSignal): Promise<void> {
    const response = await this.#request(
      path("topics", lease.topic, "work", lease.group, "settle"),
      signal,
      { ...action, ...leaseId(lease) },
    );
    if (!(await response.json()).ok) throw new Error("Missing settlement receipt");
  }

  async sealFeedback(
    lease: Lease,
    statusTopic: string,
    controlTopic: string,
    { after, signal }: ReadOptions = {},
  ): Promise<string> {
    const response = await this.#request(
      path("topics", lease.topic, "work", lease.group, "seal-feedback"),
      signal,
      { ...leaseId(lease), status_topic: statusTopic, control_topic: controlTopic, after },
    );
    const id = (await response.json()).finalization_id;
    if (!id || typeof id !== "string") throw new Error("Missing feedback seal");
    return id;
  }

  complete(
    lease: Lease,
    statusTopic: string,
    event: TaskEvent,
    finalizationId?: string,
    signal?: AbortSignal,
  ) {
    checkEvent(event, lease.record.event.task_id);
    if (!isTerminal(event)) throw new TypeError("Completion requires a terminal status");
    return this.#write(
      path("topics", lease.topic, "work", lease.group, "complete"),
      { ...leaseId(lease), status_topic: statusTopic, event, finalization_id: finalizationId },
      signal,
    );
  }
}
