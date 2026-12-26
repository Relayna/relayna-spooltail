# @relayna/spooltail

An ESM client for Spooltail over HTTP and server-sent events. The core package has no runtime dependencies. React 18+ is optional and only used by `@relayna/spooltail/react`.

Build from the repository root with Node.js 24+.

```sh
(cd typescript && npm ci --ignore-scripts && npm pack)
```

In your application, run `npm install /path/to/typescript/relayna-spooltail-1.5.0.tgz`. With a local broker running on loopback, try the following in an ES module.

```js
import { SpooltailClient } from "@relayna/spooltail";

const broker = new SpooltailClient("http://127.0.0.1:7474");
await broker.publish("demo.status", {
  task_id: "sample", event_id: "done", status: "completed"
});
for await (const event of broker.watch("demo.status", "sample")) {
  console.log(event.status);
}
```

Keep operator credentials on a trusted server. For browser applications, authorize each request at a same-origin gateway. See the [TypeScript guide](https://relayna.github.io/relayna-spooltail/typescript/) for hooks, task controls, cursor handling and read-only replay.
