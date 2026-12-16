<script>
  import { cx as cn } from "tailwind-variants/lite";

  let {
    ref = $bindable(null),
    class: className,
    children,
    ...restProps
  } = $props();
</script>

<td bind:this={ref} data-slot="table-cell" class={cn("p-3.5 text-[14px] wrap-anywhere", className)} {...restProps}>
  {@render children?.()}
</td>
