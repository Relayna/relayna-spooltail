<script>
  import { cx as cn } from "tailwind-variants/lite";

  let {
    ref = $bindable(null),
    value = $bindable(),
    type,
    files = $bindable(),
    class: className,
    "data-slot": dataSlot = "input",
    ...restProps
  } = $props();
</script>

{#if type === "file"}
  <input
    bind:this={ref}
    data-slot={dataSlot}
    class={cn(
      "w-full min-w-0 min-h-10 rounded-lg border border-solid border-input bg-control px-3 py-2 text-foreground shadow-xs placeholder:text-muted-foreground focus-visible:border-ring disabled:pointer-events-none disabled:opacity-50",
      className
    )}
    type="file"
    bind:files
    bind:value
    {...restProps}
  />
{:else}
  <input
    bind:this={ref}
    data-slot={dataSlot}
    class={cn(
      "w-full min-w-0 min-h-10 rounded-lg border border-solid border-input bg-control px-3 py-2 text-foreground shadow-xs placeholder:text-muted-foreground focus-visible:border-ring disabled:pointer-events-none disabled:opacity-50",
      className
    )}
    {type}
    bind:value
    {...restProps}
  />
{/if}
