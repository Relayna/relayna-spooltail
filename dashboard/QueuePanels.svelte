<script>
  import Button from "./ui/Button.svelte";
  import Card from "./ui/Card.svelte";
  import { num, bytes, shareLabel } from "./model.mjs";
  import Distribution from "./Distribution.svelte";
  import Facts from "./Facts.svelte";

  let { data, compact, filtered = false } = $props();
  let usable = $derived(data.capacity?.usable_bytes);
  let available = $derived(data.capacity?.available_bytes);
  let known = $derived(Number.isFinite(usable) && Number.isFinite(available) && available >= 0 && available <= usable);
  let used = $derived(usable - available);
  let fraction = $derived(known && usable ? used / usable : 0);
  let usage = $derived(!known ? "Unavailable" : !usable ? "No usable space" : shareLabel(fraction * 100) + " used");

  let queue = $derived(data.queue);
  let items = $derived(compact ? queue?.items ?? [] : data.items);
  let count = $derived(compact ? queue?.queue_depth : data.total_queue_depth);
  const valid = n => Number.isSafeInteger(n) && n >= 0;
  let rows = $derived(items.map(q => ({
    name: q.topic, group: q.group, value: valid(q.queue_depth) ? q.queue_depth : null,
  })));
  let total = $derived(valid(count) && rows.every(r => r.value != null) &&
    rows.reduce((sum, r) => sum + r.value, 0) <= count ? count : null);
</script>

{#if compact && data.waiting_input?.tasks > 0}
  {@const waiting = data.waiting_input}
  <a class="wait-banner" href="#tasks?activity=waiting">
    <span class="wait-icon"><svg aria-hidden="true"><use href="#i-message"/></svg></span>
    <span><strong>{num(waiting.tasks)} {waiting.tasks === 1 ? "task" : "tasks"} waiting for input</strong>
      <small>{num(waiting.deliveries)} deferred {waiting.deliveries === 1 ? "delivery" : "deliveries"} · Included in delayed work</small>
    </span>
    <span class="wait-action">View tasks <svg aria-hidden="true"><use href="#i-arrow-right"/></svg></span>
  </a>
{/if}

<Card id="queue-storage" aria-labelledby="storage-title">
  <div class="row chart-heading">
    <h2 id="storage-title"><svg aria-hidden="true"><use href="#i-hard-drive"/></svg> Storage utilization</h2>
    <strong id="storage-percent">{usage}</strong>
  </div>
  <meter id="storage-meter" min="0" max="1" aria-labelledby="storage-title" aria-describedby="storage-note"
    value={fraction} aria-valuetext={usage} hidden={!known || !usable}></meter>
  <div class="row" id="storage-reading" hidden={!known}>
    <span id="storage-used">{known && usable ? bytes(used) + " used of " + bytes(usable) + " usable" : ""}</span>
    <strong id="storage-available">{known ? bytes(available) + " available" : ""}</strong>
  </div>
  <small id="storage-note">100% means no space remains for new messages. Usage includes other files and space reserved for pending writes on the shared volume.</small>
</Card>

<Card class="distribution" id="queue-chart" aria-labelledby="chart-title" hidden={!compact && !rows.length}>
  <div class="row chart-heading">
    <h2 id="chart-title">Queue distribution</h2>
    <small id="chart-scale" hidden={compact}>{total == null ? "Queue shares unavailable" : !total ? (filtered ? "Matching queues are empty" : "All queues are empty")
      : "Share of " + num(total) + (total === 1 ? " message" : " messages") + (filtered ? " across matching queues" : " across all queues")}</small>
    <Button variant="link" size="xs" id="view-queues" href="#queues" hidden={!compact}>View queues <svg aria-hidden="true"><use href="#i-arrow-right"/></svg></Button>
  </div>
  <div class="row" id="queue-summary" hidden={!compact}>
    <div class="reading">
      <strong class="total" id="queue-depth">{num(count)} {count === 1 ? "message" : "messages"}</strong>
      <small id="queue-groups">{!queue ? "Queue data unavailable" : !queue.groups ? "No known work groups"
        : "across " + num(queue.groups) + (queue.groups === 1 ? " work group" : " work groups")}</small>
    </div>
    <dl id="queue-states">
      <Facts pairs={[["Ready", num(queue?.ready)], ["Leased", num(queue?.leased)], ["Delayed", num(queue?.delayed)]]}/>
    </dl>
  </div>
  <small id="distribution-note" hidden={!rows.length}>100% means one queue holds all outstanding messages{filtered ? " in the filtered set" : ""}. Queues have no fixed message limit.</small>
  <Distribution id="queue" title="chart-title" description="chart-scale distribution-note" {rows} {total} {compact}/>
</Card>
