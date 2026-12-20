<script>
  import Badge from "./ui/Badge.svelte";
  import Card from "./ui/Card.svelte";
  import Table from "./Table.svelte";
  import { num, taskUrl, date } from "./model.mjs";
  let { bridge, detail = false } = $props();

  const labels = {
    intent: "Submitting", pending: "Pending", polling: "Polling", approval: "Approval",
    streaming: "Streaming", reserved: "Reserved", outcome_unknown: "Outcome unknown",
    completed: "Completed", cancelled: "Cancelled", failed: "Failed", ready: "Ready",
  };
</script>

{#snippet usage(count, limit)}
  {#if limit == null}{num(count)}
  {:else if count >= limit}<Badge variant="warning">{num(count)} / {num(limit)}</Badge>
  {:else}{num(count)} / {num(limit)}{/if}
{/snippet}

<Card size="flush" class="bridge" aria-label="Bridge operations">
  {#if !detail}
    <div class="row listing">
      <h2>Bridge services</h2>
      <small>Usage / limit · last 60s for claims and wakes</small>
    </div>
    <Table items={bridge.services} headers={["Service / group", "In flight", "Claims", "Wakes", "Polling", "Streaming", "Approval", "Reserved", "Unknown"]}>
      {#snippet children(s, i)}
        {#if i === 0}<div class="identity"><strong>{s.service}</strong><small>{s.group}</small></div>
        {:else if i === 1}{@render usage(s.in_flight, s.max_in_flight)}
        {:else if i === 2}{#if s.max_claims_per_minute}{@render usage(s.claims, s.max_claims_per_minute)}{:else}Unlimited{/if}
        {:else if i === 3}{#if s.max_wakes_per_minute}{@render usage(s.wakes, s.max_wakes_per_minute)}{:else}Off{/if}
        {:else if i === 4}{num(s.polling)}
        {:else if i === 5}{num(s.streaming)}
        {:else if i === 6}{num(s.approval)}
        {:else if i === 7}{num(s.reserved)}
        {:else if s.outcome_unknown}<Badge variant="destructive">{num(s.outcome_unknown)}</Badge>
        {:else}0{/if}
      {/snippet}
    </Table>
  {/if}
  {#if bridge.items.length}
    <div class="row listing">
      <h2>{detail ? "Bridge checkpoint" : "Open operations"}</h2>
      {#if !detail}<small>Up to five per service · uncertain outcomes first</small>{/if}
    </div>
    <Table items={bridge.items} headers={[detail ? "Service" : "Task / service", "Phase", "Progress", "Next poll", "Deadline"]}>
      {#snippet children(r, i)}
        {#if i === 0}
          {#if detail}<strong>{r.service}</strong>
          {:else}<div class="identity"><a class="wait-link" href={taskUrl(r.task_id)}>{r.task_id}</a><small>{r.service}</small></div>{/if}
        {:else if i === 1}
          <Badge variant={r.phase === "outcome_unknown" ? "destructive" : ["approval", "reserved"].includes(r.phase) ? "warning" : "default"}>
            {labels[r.phase] ?? "Unknown"}
          </Badge>
        {:else if i === 2}
          {#if r.sequence != null}Event {num(r.sequence)}
          {:else if r.polls != null}
            <div class="identity">
              {#if r.progress != null}<strong>{num(r.progress)}%</strong>{/if}
              <small>{num(r.polls)} {r.polls === 1 ? "poll" : "polls"}</small>
            </div>
          {:else}—{/if}
        {:else if i === 3}{r.phase === "polling" && r.next_poll_ms ? date(r.next_poll_ms) : "—"}
        {:else}{r.deadline_ms ? date(r.deadline_ms) : "—"}{/if}
      {/snippet}
    </Table>
    {#if bridge.items.some(r => r.phase === "outcome_unknown" || r.phase === "reserved")}
      <p class="activity-hint">Check the provider before retrying a reserved effect or an operation with an unknown outcome.</p>
    {/if}
  {/if}
</Card>
