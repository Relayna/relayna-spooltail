<script>
  import Bridge from "./Bridge.svelte";
  import Button from "./ui/Button.svelte";
  import Card from "./ui/Card.svelte";
  import { aggregate, num, ms, bytes, age } from "./model.mjs";
  import { drawGraph } from "./traffic.mjs";
  import Facts from "./Facts.svelte";
  let { data, inspect, latency = $bindable() } = $props();
  let { samples, stats } = $derived(data);
  let publish = $derived(aggregate(samples, "publishes", "publish_ms"));
  let claim = $derived(aggregate(samples, "claims", "claim_ms"));
  let low = $derived(stats.free_bytes < stats.disk_reserve_bytes);
  let total = $derived(stats.raw_journal_bytes + stats.packed_journal_bytes);
  let packed = $derived(total ? stats.packed_journal_bytes / total : 0);
  let canvas;
  $effect(() => {
    const draw = () => drawGraph(canvas, samples, latency);
    draw();
    const observer = new ResizeObserver(draw);
    observer.observe(canvas);
    // Canvas text needs a repaint if the web font arrives after the first draw.
    document.fonts?.addEventListener("loadingdone", draw);
    return () => {
      document.fonts?.removeEventListener("loadingdone", draw);
      observer.disconnect();
    };
  });
</script>

<section id="overview" aria-label="Broker overview">
  <Card size="flush" class="metrics" aria-label="Broker metrics">
    <article>
      <h2><svg aria-hidden="true"><use href="#i-arrow-up-right"/></svg> Publish rate</h2>
      <strong id="publish-rate">{num(publish.rate)}</strong> /s
      <p id="publish-latency">{publish.mean == null ? "No publishes" : ms(publish.mean) + " mean latency"}</p>
    </article>
    <article>
      <h2><svg aria-hidden="true"><use href="#i-arrow-down-left"/></svg> Claim rate</h2>
      <strong id="claim-rate">{num(claim.rate)}</strong> /s
      <p id="claim-latency">{claim.mean == null ? "No claims" : ms(claim.mean) + " mean latency"}</p>
    </article>
    <article>
      <h2><svg aria-hidden="true"><use href="#i-key-round"/></svg> Active leases</h2>
      <strong id="leases">{num(data.active_leases)}</strong>
      <p id="waiting">{num(data.waiting_workers)} waiting for work</p>
    </article>
    <article>
      <h2><svg aria-hidden="true"><use href="#i-hard-drive"/></svg> Free disk before reserve</h2>
      <strong id="free">{bytes(stats.free_bytes)}</strong>
      <p id="reserve" class:low>{low ? "Below reserve of " : "Reserve "}{bytes(stats.disk_reserve_bytes)}</p>
    </article>
  </Card>
  {#if data.bridge}<Bridge bridge={data.bridge} />{/if}
  <div class="split">
    <Card class="graph">
      <div class="row">
        <h2>Traffic</h2>
        <div class="flex gap-0.5 rounded-xl bg-secondary p-1" role="group" aria-label="Chart metric">
          <Button size="sm" variant="ghost" id="throughput" aria-pressed={!latency} onclick={() => latency = false}>Rate</Button>
          <Button size="sm" variant="ghost" id="latency" aria-pressed={latency} onclick={() => latency = true}>Latency</Button>
        </div>
      </div>
      <div class="legend"><span>Published</span><span>Claimed</span><span id="unit">{latency ? "Mean ms" : "Events/s"}</span></div>
      <canvas id="chart" aria-hidden="true" bind:this={canvas}></canvas>
      <div class="row">
        <span id="window">{samples.length ? "Last " + samples.length + "s" : "Waiting for first sample"}</span>
        <Button size="xs" variant="link" id="samples" disabled={!samples.length} onclick={() => inspect("Traffic by second", samples)}>
          View data <svg aria-hidden="true"><use href="#i-arrow-right"/></svg>
        </Button>
      </div>
    </Card>
    <Card>
      <h2>Journal storage</h2>
      <div class="total" id="journal">{bytes(total)}</div>
      <small id="share">{total ? num(100 * packed) + "% packed" : "No journal data"}</small>
      <meter id="packed-share" min="0" max="1" aria-label="Packed share of journal bytes" value={packed} hidden={!total}></meter>
      <dl id="storage"><Facts pairs={[
        ["Raw journal", bytes(stats.raw_journal_bytes)], ["Packed journal", bytes(stats.packed_journal_bytes)],
        ["Archive pending", num(stats.archive_pending_records)], ["Retired segments", num(stats.retired_segments)],
      ]}/></dl>
    </Card>
  </div>
  <Card>
    <h2>Broker details</h2>
    <dl id="broker"><Facts pairs={[
      ["Version", data.version], ["Uptime", age(data.uptime_s * 1000)],
      ["Partitions", num(data.partitions.length)], ["Published", num(data.published_total)],
      ["Payload reads", num(stats.payload_reads)], ["Recovered frames", num(stats.recovered_frames)],
    ]}/></dl>
  </Card>
</section>
