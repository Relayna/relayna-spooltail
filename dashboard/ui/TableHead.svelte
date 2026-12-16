<script>
  import { cx as cn } from "tailwind-variants/lite";

  let {
    ref = $bindable(null),
    class: className,
    children,
    ...restProps
  } = $props();
</script>

<th bind:this={ref} data-slot="table-head" class={cn("whitespace-nowrap p-3.5 text-[12px] font-semibold text-muted-foreground", className)} {...restProps}>
  {@render children?.()}
</th>
