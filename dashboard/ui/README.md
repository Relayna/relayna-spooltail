# Spooltail UI components

These components are adapted from the [shadcn-svelte registry at bca34ee](https://github.com/huntabyte/shadcn-svelte/tree/bca34ee5996de4a66df8be376961b09a1d95cdb2/docs/src/lib/registry/ui) under its [MIT license](LICENSE.md). They are maintained locally using the manual installation approach. The source and license ship with the project. The build includes the license in the embedded JavaScript.

The registry templates use JavaScript here, with relative imports and Relayna's Tailwind theme in `../dashboard.css`. The component variants use `tailwind-variants/lite` and its class joiner. Set conflicting utilities in separate variants because the joiner preserves both classes. The card uses a section for accessible named regions. NativeSelect uses a local SVG chevron. The table wrapper accepts a container class for the responsive Dead Letters layout.

Keep the input bindings, button types, element references and data slots intact when updating from upstream. The inspection dialog uses native modality and focus handling. The animated distribution charts and traffic canvas stay in the parent directory.
