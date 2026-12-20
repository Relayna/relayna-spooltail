<script>
  import { date, num } from "./model.mjs";
  import { filterUrl } from "./filters.mjs";
  let { item } = $props();
</script>

<div class="wait-details">
  {#each item.waits as wait}
    <div class="wait-delivery">
      <div class="identity">
        <strong>Group · {wait.group}</strong>
        <small>{num(wait.deferrals)} {wait.deferrals === 1 ? "deferral" : "deferrals"}</small>
      </div>
      <div class="identity">
        <strong>{wait.wake_on_webhook
          ? (wait.wake_on_control ? "Webhook, feedback or cancellation" : "Provider webhook")
          : (wait.wake_on_control ? "Feedback or cancellation" : "Timer only")}</strong>
        <small>{wait.wake_on_control || wait.wake_on_webhook ? "Fallback" : "Eligible"} · {date(wait.eligible_at_ms)}</small>
      </div>
    </div>
  {/each}
  {#if item.more_waits}<small>Showing the first 32 groups. Filter by group to see others.</small>{/if}
  {#if item.latest_feedback}
    <small>Latest feedback · <a href={filterUrl("tasks", { task_id: item.task_id, activity: "feedback", topic: item.latest_feedback.topic })}>{item.latest_feedback.event_id}</a></small>
  {/if}
</div>
