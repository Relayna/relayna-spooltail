# Resume one task in a browser

[watch-task.js](watch-task.js) displays task updates using the browser's built-in `EventSource`. Use a same-origin page so the browser can access the broker. No package installation is required.

1. Start the [local broker](../docs/quickstart.md#start-one-broker) and [publish the two status records for T7](../docs/clients.md#try-replay-with-curl-or-websocket) on a fresh volume.
2. Open [the broker's stats URL](http://127.0.0.1:22473/stats) in a browser. In DevTools, create a local snippet with the contents of `watch-task.js` and append the call below. In an app, load the file as a classic script on a page that serves `/topics/` from the same origin.
3. Run the snippet. The console should show the completed `E42` event once. Call `stopWatching()` to disconnect early from an ongoing task.

```js
watchTask("status", "T7", {
  after: "E41",
  onStatus(event) {
    console.log(event);
    sessionStorage.setItem("status/T7", event.event_id);
  },
  onGap({ earliest_event_id }) {
    console.warn("Missing history. First retained ID", earliest_event_id);
  },
}).then(stop => { window.stopWatching = stop; }).catch(console.error);
```

**Reload.** Replace `after: "E41"` with `after: sessionStorage.getItem("status/T7")`. If the saved ID is already the terminal result, the example displays it from `/latest` and avoids opening an empty stream. Otherwise the browser requests every retained update after that ID, even when the latest result is terminal. Omit `after` for a fresh replay.

**Disconnect.** While the stream is open, [EventSource automatically retries a transient disconnect with the last event ID](https://html.spec.whatwg.org/multipage/server-sent-events.html#the-last-event-id-header). The broker prefers this header over the initial `?after=` query. The example closes the connection on completion, failure, cancellation, a broker error or a gap. A failed initial `/latest` request rejects the call. A permanently closed stream reports an error through `onError`.

**Gap.** Try `after: "unknown"`. Decide whether missing history is acceptable. To replay all retained statuses, call `watchTask` again without `after`. Using the earliest retained ID as a cursor would skip that record. Readers that require every transition must recover the missing range elsewhere first.

Use this pattern for an idempotent status display. The browser tracks delivery independently of application processing. For durable consumers, persist progress after applying each update and use [checkpointed replay](../docs/delivery.md).

Run the tests from the repository root with `node --test tests/watch-task.test.mjs`.
