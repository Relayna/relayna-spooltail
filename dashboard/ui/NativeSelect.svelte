<script>
  import { cx as cn } from "tailwind-variants/lite";

  let {
    ref = $bindable(null),
    value = $bindable(),
    class: className,
    size = "default",
    children,
    ...restProps
  } = $props();
</script>

<div
  class={cn(
    "group/native-select relative min-w-0 has-[select:disabled]:opacity-50",
    className
  )}
  data-slot="native-select-wrapper"
  data-size={size}
>
  <select
    bind:value
    bind:this={ref}
    data-slot="native-select"
    data-size={size}
    class="w-full min-h-[38px] cursor-pointer appearance-none truncate rounded-lg border border-solid border-input bg-control py-1.5 pr-8 pl-3 text-primary font-semibold shadow-xs hover:border-primary disabled:pointer-events-none data-[size=sm]:pl-2.5 data-[size=sm]:pr-6 data-[size=sm]:text-[13px]"
    {...restProps}
  >
    {@render children?.()}
  </select>
  <svg aria-hidden="true" data-slot="native-select-icon"
    class="pointer-events-none absolute top-1/2 right-2 size-4 -translate-y-1/2 text-primary" viewBox="0 0 24 24">
    <path d="m6 9 6 6 6-6"/>
  </svg>
</div>
