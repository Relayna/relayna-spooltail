import { filterValues } from "./filters.mjs";

// Requests stay on the broker origin and work through a common URL prefix.
export const pages = {
  overview: "Overview", queues: "Queues", tasks: "Task explorer",
  "dead-letters": "Dead letters", consumers: "Consumers",
};

export function route(hash) {
  const [name, search] = hash.slice(1).split("?");
  const page = Object.hasOwn(pages, name) ? name : "overview";
  const { task_id: task = "", ...filters } = filterValues(page, Object.fromEntries(new URLSearchParams(search)));
  return Object.keys(filters).length ? { page, task, filters } : { page, task };
}

export function taskUrl(task) {
  return task ? "#tasks?" + new URLSearchParams({ task_id: task }) : "#tasks";
}

export function pageUrl({ page, task, filters }, cursor) {
  const params = new URLSearchParams();
  if (task) params.set("task_id", task);
  for (const [key, value] of Object.entries(filters ?? {})) params.set(key, value);
  if (cursor != null) params.set(page === "tasks" ? "before" : "after", cursor);
  return "./api/" + page + (params.size ? "?" + params : "");
}

export function queueUrl(topic, group) {
  const segment = value => {
    if (!value || value === "." || value === "..") {
      throw new Error("This identifier cannot be used in a browser URL.");
    }
    return encodeURIComponent(value);
  };
  return `../topics/${segment(topic)}/work/${segment(group)}`;
}

export function deadLetterUrl({ topic, group, offset }) {
  if (!Number.isSafeInteger(offset) || offset <= 0) {
    throw new Error("Cannot safely inspect this offset in a browser.");
  }
  return `${queueUrl(topic, group)}/dead-letters/${offset}`;
}

// Never post a rounded integer or silently redrive a newer generation than inspected.
export function redriveRequest(item, detail) {
  const { generation, record } = detail;
  if (!Number.isSafeInteger(generation) || generation <= 0 || generation !== item.generation ||
      record.offset !== item.offset || record.event.task_id !== item.task_id ||
      record.event.event_id !== item.event_id) {
    throw new Error("This dead letter changed. Close the dialog and refresh the list.");
  }
  return [deadLetterUrl(item) + "/redrive", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ generation }),
  }];
}

export async function request(url, options = {}, send = fetch) {
  const response = await send(url, {
    mode: "same-origin", cache: "no-store", redirect: "error",
    ...options, signal: options.signal ?? AbortSignal.timeout(15_000),
  });
  const result = await response.json().catch(() => null);
  if (!response.ok) {
    throw new Error(`HTTP ${response.status} · ${result?.error || response.statusText || "Request failed"}`);
  }
  if (!result || typeof result !== "object") throw new Error("Expected a JSON broker response.");
  return result;
}

// A slower earlier page request must never overwrite a new search or selection.
export function latestRequest(send) {
  let current;
  return async (url, timeoutMs = 15_000) => {
    current?.abort();
    const token = current = new AbortController();
    const timeout = setTimeout(() => token.abort(), timeoutMs);
    try {
      const data = await send(url, { signal: token.signal });
      if (token === current) return data;
    } catch (error) {
      if (token === current) throw error;
    } finally {
      clearTimeout(timeout);
    }
  };
}

export const decimal = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });
export const num = value => Number.isFinite(value) ? decimal.format(value) : "—";
export const ms = value => Number.isFinite(value) ? num(value) + " ms" : "—";
export const clock = timestamp => new Date(timestamp).toLocaleTimeString();
export const date = timestamp => timestamp == null ? "Unknown time" : new Date(timestamp).toLocaleString();

export function bytes(value) {
  if (!Number.isFinite(value)) return "—";
  const units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
  let i = 0;
  while (value >= 1024 && i < units.length - 1) { value /= 1024; i++; }
  return num(value) + " " + units[i];
}

export function age(value) {
  if (value == null) return "—";
  if (value < 1000) return ms(value);
  if (value < 60_000) return Math.floor(value / 1000) + "s";
  const minutes = Math.floor(value / 60_000);
  if (minutes < 60) return minutes + "m";
  if (minutes < 1440) return Math.floor(minutes / 60) + "h " + minutes % 60 + "m";
  return Math.floor(minutes / 1440) + "d " + Math.floor(minutes / 60) % 24 + "h";
}

export function aggregate(samples, count, latency) {
  let events = 0, measured = 0, elapsed = 0;
  for (const sample of samples) {
    events += sample[count];
    if (sample[latency] != null) {
      measured += sample[count];
      elapsed += sample[latency] * sample[count];
    }
  }
  return {
    rate: samples.length ? events / samples.length : null,
    mean: measured ? elapsed / measured : null,
  };
}

export function shareLabel(percent) {
  if (percent > 0 && percent < 0.01) return "<" + num(0.01) + "%";
  if (percent > 99.99 && percent < 100) return ">" + num(99.99) + "%";
  return num(percent) + "%";
}

export function deadSummary(items, paged) {
  const queues = new Set(items.map(d => JSON.stringify([d.topic, d.group])));
  const partitions = new Set(items.map(d => d.partition ?? 0));
  const count = (n, label) => num(n) + " " + label + (n === 1 ? "" : "s");
  return (paged ? "This page · " : "") + [
    count(items.length, "message"), count(queues.size, "queue"), count(partitions.size, "partition"),
  ].join(" · ");
}

export const listTitles = {
  queues: "Queue details", consumers: "Stream assignments",
  "dead-letters": "Waiting for review", tasks: "Recent events",
};
export const emptyMessages = {
  queues: "No work groups found. Inspect a topic and group directly or wait for a worker to claim a task.",
  consumers: "No stream subscriptions found. Stream groups appear after a reader joins or saves progress.",
  "dead-letters": "No dead letters to review.",
  tasks: "No retained events found. Publish a task to start a timeline.",
};
