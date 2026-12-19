<script>
  import { cx as cn } from "tailwind-variants/lite";

  let {
    ref = $bindable(null),
    class: className,
    children,
    ...restProps
  } = $props();
</script>

<tr
  bind:this={ref}
  data-slot="table-row"
  class={cn("motion-safe:transition-colors hover:bg-accent/50 has-aria-expanded:bg-accent", className)}
  {...restProps}
>
  {@render children?.()}
</tr>
