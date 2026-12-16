<script module>
  import { tv, cx as cn } from "tailwind-variants/lite";

  export const buttonVariants = tv({
    base: "group/button inline-flex shrink-0 cursor-pointer items-center justify-center gap-2 whitespace-nowrap rounded-lg text-[13px] font-semibold select-none motion-safe:transition-colors disabled:pointer-events-none disabled:opacity-50 [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg]:size-4",
    variants: {
      variant: {
        default: "border-primary bg-primary text-primary-foreground hover:bg-primary-hover shadow-xs",
        outline: "border border-input bg-control text-primary shadow-xs hover:border-primary hover:bg-accent",
        secondary: "border-transparent bg-secondary text-secondary-foreground hover:bg-accent",
        ghost: "border-transparent bg-transparent text-muted-foreground hover:text-primary aria-pressed:bg-control aria-pressed:text-primary aria-pressed:shadow-sm",
        destructive: "border-destructive bg-destructive text-white hover:opacity-90",
        link: "border-none bg-transparent text-primary underline-offset-4 hover:underline",
      },
      size: {
        default: "min-h-[38px] px-3 py-2",
        xs: "min-h-7 p-0",
        sm: "min-h-8 px-3 py-1",
        lg: "min-h-11 px-4 py-2",
        icon: "size-[38px] p-0",
        "icon-xs": "size-7 p-0",
        "icon-sm": "size-8 p-0",
        "icon-lg": "size-11 p-0",
      },
    },
    defaultVariants: {
      variant: "default",
      size: "default",
    },
  });
</script>

<script>
  let {
    class: className,
    variant = "default",
    size = "default",
    ref = $bindable(null),
    href = undefined,
    type = "button",
    disabled,
    children,
    ...restProps
  } = $props();
</script>

{#if href}
  <a
    bind:this={ref}
    data-slot="button"
    class={cn(buttonVariants({ variant, size }), className)}
    href={disabled ? undefined : href}
    aria-disabled={disabled}
    role={disabled ? "link" : undefined}
    tabindex={disabled ? -1 : undefined}
    {...restProps}
  >
    {@render children?.()}
  </a>
{:else}
  <button
    bind:this={ref}
    data-slot="button"
    class={cn(buttonVariants({ variant, size }), className)}
    {type}
    {disabled}
    {...restProps}
  >
    {@render children?.()}
  </button>
{/if}
