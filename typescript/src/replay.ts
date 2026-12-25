export type TaskEvent = {
  task_id: string;
  event_id: string;
  status?: string;
  [field: string]: unknown;
};

export interface Position {
  offset: number;
  partition?: number;
}

export interface TaskRecord<E extends TaskEvent = TaskEvent> extends Position {
  event: E;
}

export interface TraceRecord extends TaskRecord {
  topic: string;
}

export function isTerminal(event: TaskEvent): boolean {
  return typeof event.status === "string" && /^(completed|failed|cancelled)$/i.test(event.status);
}

export function checkEvent(event: TaskEvent, taskId?: string): void {
  if (
    typeof event?.task_id !== "string" ||
    !event.task_id ||
    typeof event.event_id !== "string" ||
    !event.event_id ||
    (taskId !== undefined && event.task_id !== taskId)
  ) {
    throw new TypeError("Expected an event for the requested task");
  }
}

export function positive(value: number): number {
  if (!Number.isSafeInteger(value) || value < 1) throw new RangeError("Unsafe broker integer");
  return value;
}

/** Project a retained capture in journal order. No transport or user code is needed. */
export function replay<R extends TraceRecord>(records: readonly R[]) {
  const previous = new Map<string, R>();
  const ordered = [...records].sort((a, b) => a.offset - b.offset);
  return ordered.map((record, i) => {
    const { event, topic, offset } = record;
    checkEvent(event, ordered[0]!.event.task_id);
    positive(offset);
    if (!topic || ordered[i - 1]?.offset === offset) throw new TypeError("Invalid replay capture");
    const prior = previous.get(topic);
    previous.set(topic, record);
    const keys = new Set([...Object.keys(prior?.event ?? {}), ...Object.keys(event)]);
    const changes = [...keys].filter(
      (k) =>
        k !== "event_id" &&
        k !== "task_id" &&
        JSON.stringify(prior?.event[k]) !== JSON.stringify(event[k]),
    );
    return { record, previous: prior, changes, terminal: isTerminal(event) };
  });
}
