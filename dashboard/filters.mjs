// The same allowlist drives the form, shareable fragments and broker queries.
// Pagination cursors are always owned by the page stack, never by a fragment.
const search = (label, key = "q") => ({ key, label, type: "search" });
const select = (key, label, all, options) => ({ key, label, all, options });
const number = (key, label, min = 0) => ({ key, label, type: "number", min });
const topic = select("topic", "Topic", "All topics");
const group = select("group", "Group", "All groups");
const partition = select("partition", "Partition", "Any partition");
const offsets = [number("min_offset", "From offset", 1), number("max_offset", "Through offset", 1)];

export const fields = {
  queues: [
    search("Search topic or group"),
    select("state", "Queue state", "All states", {
      active: "Has messages", empty: "Empty", ready: "Has ready work", leased: "Has leases",
      delayed: "Has delayed work", waiting: "Waiting for input", dead: "Has dead letters", retrying: "Retried in last minute",
    }),
    topic, group, number("min_depth", "Min messages"), number("max_depth", "Max messages"),
  ],
  tasks: [
    search("Exact task ID", "task_id"),
    select("status", "Event status", "All statuses", {
      queued: "Queued", running: "Running", retrying: "Retrying", completed: "Completed",
      failed: "Failed", cancelled: "Cancelled", Event: "Event (no status)",
    }),
    select("activity", "Activity", "All activity", {
      waiting: "Waiting for input", feedback: "Feedback", cancel: "Cancellation requests",
    }),
    topic, group, partition, search("Task or event ID contains"), ...offsets,
  ],
  "dead-letters": [
    search("Search reason, task, event, topic or group"),
    select("state", "Failure reason", "All reasons", { reason: "Reason supplied", missing: "No reason" }),
    topic, group, partition, ...offsets,
  ],
  consumers: [
    search("Search topic, group or member"),
    select("state", "Assignment", "All assignments", { assigned: "Assigned", unassigned: "Unassigned", manual: "Manual" }),
    topic, group, partition,
    select("health", "Progress", "All progress", { behind: "Behind", "caught-up": "Caught up", gap: "Retention gap" }),
    number("min_lag", "Minimum lag"),
  ],
};

export function filterValues(page, input) {
  const result = {};
  for (const field of fields[page] ?? []) {
    const value = input[field.key];
    if (value != null && value !== "") result[field.key] = String(value);
  }
  return result;
}

export function filterUrl(page, values) {
  const params = new URLSearchParams(filterValues(page, values));
  return "#" + page + (params.size ? "?" + params : "");
}
