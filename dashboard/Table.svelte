<script>
  import Root from "./ui/Table.svelte";
  import Header from "./ui/TableHeader.svelte";
  import Body from "./ui/TableBody.svelte";
  import Row from "./ui/TableRow.svelte";
  import Head from "./ui/TableHead.svelte";
  import Cell from "./ui/TableCell.svelte";

  let { headers, items, children, style = "" } = $props();
</script>

<Root containerClass={style}>
  <Header>
    <Row>{#each headers as h}<Head scope="col">{h}</Head>{/each}</Row>
  </Header>
  <Body>
    {#each items as item}
      <Row>
        {#each headers as h, index}
          <Cell data-label={h}>{@render children(item, index)}</Cell>
        {/each}
      </Row>
    {/each}
  </Body>
</Root>
