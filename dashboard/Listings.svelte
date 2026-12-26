<script>
  import Bridge from "./Bridge.svelte";
  import Badge from "./ui/Badge.svelte";
  import Button from "./ui/Button.svelte";
  import Card from "./ui/Card.svelte";
  import { listTitles, emptyMessages, taskUrl, deadSummary, num, age, date } from "./model.mjs";
  import Partitions from "./Partitions.svelte";
  import Status from "./Status.svelte";
  import Timeline from "./Timeline.svelte";
  import WaitDetails from "./WaitDetails.svelte";
  import { filterUrl } from "./filters.mjs";
  import Table from "./Table.svelte";

  let { view, data, page, next, previous, inspect, topic = $bindable() } = $props();
  let items = $derived(data?.items ?? []);
  const activityTitles = { waiting: "Waiting for input", feedback: "Feedback received", cancel: "Cancellation requests" };
  let activity = $derived(view.filters?.activity);
  let paged = $derived(page > 1 || data?.next != null);

</script>

{#snippet identity(label, detail)}
  <div class="identity"><strong>{label}</strong><small>{detail}</small></div>
{/snippet}

<section id="browser" aria-labelledby="title">
  {#if view.page === "consumers" && data}
    {#if view.filters?.topic}
      <Partitions {data} topic={view.filters.topic} fixed/>
    {:else}
      <Partitions {data} bind:topic/>
    {/if}
  {/if}
  {#if view.task && data?.bridge?.items?.length}
    <Bridge bridge={data.bridge} detail />
  {/if}
  <Card size="flush">
    <div class="row listing">
      <h2 id="list-title">{view.task ? "Timeline · " + view.task : activityTitles[activity] ?? listTitles[view.page]}</h2>
      {#if view.task && items.length}
        <Button variant="outline" aria-haspopup="dialog" onclick={() => inspect("Execution debugger", view.task)}>Debug execution</Button>
      {:else if view.page === "dead-letters" && items.length}
        <small id="dead-summary">{deadSummary(items, paged)}</small>
      {:else if view.page === "queues"}
        <Button variant="outline" id="lookup" onclick={() => inspect("Inspect queue")}><svg aria-hidden="true"><use href="#i-search"/></svg> Inspect queue</Button>
      {/if}
    </div>
    {#if view.task && data?.waiting_input?.deliveries && activity !== "waiting"}
      <a class="timeline-summary" href={filterUrl("tasks", { task_id: view.task, activity: "waiting" })}>
        <span><svg aria-hidden="true"><use href="#i-message"/></svg> Waiting for input</span>
        <span>View {num(data.waiting_input.deliveries)} deferred {data.waiting_input.deliveries === 1 ? "delivery" : "deliveries"}
          <svg aria-hidden="true"><use href="#i-arrow-right"/></svg></span>
      </a>
    {/if}
    {#if activity === "waiting"}
      <p class="activity-hint">These tasks were deferred by a worker. Each delivery shows which events can wake it before its fallback timer.</p>
    {:else if activity === "feedback" || activity === "cancel"}
      <p class="activity-hint">{activity === "feedback" ? "Events on .feedback topics. Receipt does not confirm that a worker applied the input." : "Events on .cancel topics. Check the task timeline for the outcome."}</p>
    {/if}
    <div id="content">
      {#if data && !items.length}
        <p class="empty">{page > 1 ? "No more results on this page."
          : activity === "waiting" && data.waiting_input?.tasks === 0 ? "No tasks are waiting for input."
          : view.filters ? "No matches. Change a filter or clear all filters to see more results."
          : view.task ? "No retained events found for this task ID." : emptyMessages[view.page]}</p>
      {:else if items.length}
        {#if view.page === "queues"}
          <Table {items} headers={["Topic / group", "Messages", "Ready", "Leased", "Delayed", "Dead", "Oldest ready", "Retries/min"]}>
            {#snippet children(q, i)}
              {#if i === 0}
                <div class="identity"><strong><Button size="xs" variant="link" onclick={() => inspect("Inspect queue", q)}>{q.topic}</Button></strong><small>{q.group}</small></div>
              {:else if i === 1}<strong class="message-count">{num(q.queue_depth)}</strong>
              {:else if i === 2}{num(q.ready)}
              {:else if i === 3}{num(q.leased)}
              {:else if i === 4}{num(q.delayed)}
                {#if q.waiting_input}
                  <a class="wait-link" href={filterUrl("tasks", { activity: "waiting", topic: q.topic, group: q.group })}>
                    {num(q.waiting_input)} waiting for input
                  </a>
                {/if}
              {:else if i === 5}{#if q.dead_lettered}<Badge variant="warning">{num(q.dead_lettered)}</Badge>{:else}0{/if}
              {:else if i === 6}{age(q.oldest_ready_age_ms)}
              {:else}{num(q.retries_per_minute)}{/if}
            {/snippet}
          </Table>
        {:else if view.page === "consumers"}
          <Table {items} headers={["Topic / group", "Partition", "Assigned to", "Lease expires", "Checkpoint", "Latest", "Lag"]}>
            {#snippet children(c, i)}
              {#if i === 0}{@render identity(c.topic, c.group)}
              {:else if i === 1}{c.partition ?? "All"}
              {:else if i === 2}
                {#if !c.managed}Manual{:else if c.member_id == null}<Badge variant="warning">Unassigned</Badge>
                {:else}{@render identity(c.member_id, "Assignment " + c.assignment_epoch)}{/if}
              {:else if i === 3}{c.lease_until_ms == null ? "—" : date(c.lease_until_ms)}
              {:else if i === 4}{c.checkpoint}
              {:else if i === 5}{c.latest_offset ?? "—"}
              {:else if c.retention_gap}
                <div class="identity"><strong>{num(c.lag)}</strong><small><Badge variant="warning">Retention gap</Badge></small></div>
              {:else}{num(c.lag)}{/if}
            {/snippet}
          </Table>
        {:else if view.page === "dead-letters"}
          <Table {items} style="dead-list" headers={["Failure reason / task", "Topic / work group", "Delivery", "Action"]}>
            {#snippet children(d, i)}
              {#if i === 0}
                <div class="failure">
                  <svg class="failure-icon" aria-hidden="true"><use href="#i-alert"/></svg>
                  <div class="identity"><strong>{d.reason || "No reason supplied"}</strong><small><a href={taskUrl(d.task_id)}>{d.task_id}</a></small></div>
                </div>
              {:else if i === 1}{@render identity(d.topic, d.group)}
              {:else if i === 2}
                <div class="delivery">
                  <span>Partition <strong>{d.partition ?? 0}</strong></span>
                  <span>Offset <strong>{d.offset}</strong></span>
                  <Badge>Generation {d.generation}</Badge>
                </div>
              {:else}
                <Button variant="outline" class="inspect-dead" aria-label="Inspect {d.task_id} in {d.group} at offset {d.offset}"
                  aria-haspopup="dialog" onclick={() => inspect("Dead letter", d)}>Inspect</Button>
              {/if}
            {/snippet}
          </Table>
        {:else if view.task}
          <Timeline {items} {inspect}/>
        {:else if activity === "waiting"}
          <ul class="waiting-list">
            {#each items as t}
              <li>
                <div class="identity"><a href={taskUrl(t.task_id)}>{t.task_id}</a><small>{t.topic} · Offset {t.offset}</small></div>
                <WaitDetails item={t}/>
              </li>
            {/each}
          </ul>
        {:else if activity === "feedback" || activity === "cancel"}
          <ul class="waiting-list">
            {#each items as t}
              <li>
                <div class="identity"><a href={taskUrl(t.task_id)}>{t.task_id}</a><small>{t.topic} · Offset {t.offset}</small></div>
                <div class="control-info">
                  <div class="identity"><strong>{activity === "feedback" ? "Feedback ID" : "Event ID"} · {t.event_id}</strong><small>{date(t.accepted_at_ms)}</small></div>
                  <Button variant="outline" size="sm" aria-haspopup="dialog" onclick={() => inspect("Event payload", t.event)}>Payload</Button>
                </div>
              </li>
            {/each}
          </ul>
        {:else}
          <Table {items} headers={["Task", "Topic", "Status", "Partition", "Offset", "Accepted"]}>
            {#snippet children(t, i)}
              {#if i === 0}<a href={taskUrl(t.task_id)}>{t.task_id}</a>
              {:else if i === 1}{t.topic}
              {:else if i === 2}<Status item={t}/>
                {#if t.waits?.length}<a class="wait-link" href={taskUrl(t.task_id)}>Waiting for input</a>{/if}
              {:else if i === 3}{t.partition ?? 0}
              {:else if i === 4}{t.offset}
              {:else}{date(t.accepted_at_ms)}{/if}
            {/snippet}
          </Table>
        {/if}
      {/if}
    </div>
    {#if paged && data}
      <footer class="row">
        <span id="page">Page {page}</span>
        <div class="flex items-center gap-2 max-[480px]:gap-1.5">
          <Button variant="outline" id="previous" disabled={page === 1} onclick={previous}><svg aria-hidden="true"><use href="#i-chevron-left"/></svg> Previous</Button>
          <Button variant="outline" id="next" disabled={data.next == null} onclick={next}>Next <svg aria-hidden="true"><use href="#i-chevron-right"/></svg></Button>
        </div>
      </footer>
    {/if}
  </Card>
</section>
