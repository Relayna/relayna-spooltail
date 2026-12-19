<script>
  import { cx as cn } from "tailwind-variants/lite";

  let {
    ref = $bindable(null),
    class: className,
    children,
    ...restProps
  } = $props();
</script>

<tbody bind:this={ref} data-slot="table-body" class={cn("divide-y divide-solid divide-border", className)} {...restProps}>
  {@render children?.()}
</tbody>
