<script>
  import { num, shareLabel } from "./model.mjs";
  let { id, title, description, rows, total, compact = false } = $props();
  const ticks = [0, 25, 50, 75, 100];
</script>

<svg class="distribution-axis" id={id + "-axis"} class:empty-scale={compact || !total} aria-hidden="true">
  {#if !compact && total}
    {#each ticks as tick}
      <text x={tick + "%"} y="14" text-anchor={!tick ? "start" : tick === 100 ? "end" : "middle"}>{tick}%</text>
    {/each}
  {/if}
</svg>
<dl class="distribution-bars" class:queue-grid={compact} id={id + "-bars"} aria-labelledby={title} aria-describedby={description}>
  {#each rows as { name, group, value }}
    {@const percent = total ? value / total * 100 : 0}
    <div>
      <dt>
        {#if group != null}
          <div class="identity"><strong>{name}</strong><small>{group}</small></div>
        {:else}
          <strong>{name}</strong>
        {/if}
      </dt>
      <dd>
        <span>{num(value)}</span>
        {#if total != null}
          <svg class="tube" aria-hidden="true">
            <use href="#liquid" height="100%" width={percent + "%"}/>
            {#each ticks.slice(1, -1) as tick}
              <rect x={tick + "%"} width="1" height="100%" class={tick < percent ? "wet" : "dry"}/>
            {/each}
          </svg>
        {/if}
        <small>{total ? shareLabel(percent) : "—"}</small>
      </dd>
    </div>
  {/each}
</dl>
