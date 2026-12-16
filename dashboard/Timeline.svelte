<script>
  import Badge from "./ui/Badge.svelte";
  import Button from "./ui/Button.svelte";
  import { date } from "./model.mjs";
  import Status from "./Status.svelte";
  let { items, inspect } = $props();
  const states = { pending: "Leased", done: "Settled", dead: "Dead letter", retry: "Retry" };
</script>

<ol class="timeline">
  {#each items as t}
    <li>
      <div class="row">
        <div class="identity"><strong>{t.topic}</strong><small>{date(t.accepted_at_ms)}</small></div>
        <Status event={t.event}/>
      </div>
      <div class="row">
        <span>{t.event_id} · Offset {t.offset} · Partition {t.partition ?? 0}</span>
        <Button size="xs" variant="link" onclick={() => inspect("Event payload", t.event)}>Payload</Button>
      </div>
      {#if t.leases.length}
        <ol aria-label="Lease history">
          {#each t.leases as lease}
            <li>
              <Badge variant={lease.state === "dead" ? "warning" : "default"}>{states[lease.state] ?? lease.state}</Badge>
              <span>{lease.group} · Generation {lease.generation}</span>
              <small>{date(lease.at_ms)}{#if ["pending", "retry"].includes(lease.state) && lease.visible_at_ms}
                · {lease.state === "pending" ? "Lease deadline" : "Retry eligible"} {date(lease.visible_at_ms)}{/if}</small>
              {#if lease.reason}<small>{lease.reason}</small>{/if}
            </li>
          {/each}
        </ol>
      {/if}
    </li>
  {/each}
</ol>
