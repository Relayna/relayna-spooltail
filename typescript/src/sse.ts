export class Disconnected extends Error {}

// Parse the broker's UTF-8 SSE frames across arbitrary network chunk boundaries.
// Never acknowledge a partial final frame. The next connection will replay it.
export async function* frames(body: ReadableStream<Uint8Array>) {
  const reader = body.getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let buffer = "";
  try {
    while (true) {
      const { done, value } = await reader.read().catch((error) => {
        if (error instanceof TypeError) throw new Disconnected(error.message, { cause: error });
        throw error;
      });
      if (done) return;
      buffer += decoder.decode(value, { stream: true });
      let boundary;
      while ((boundary = /\r?\n\r?\n/.exec(buffer))) {
        const block = buffer.slice(0, boundary.index);
        buffer = buffer.slice(boundary.index + boundary[0].length);
        let kind = "";
        const data: string[] = [];
        for (const line of block.split(/\r?\n/)) {
          if (line.startsWith("event:")) kind = line.slice(6).trim();
          if (line.startsWith("data:")) data.push(line.slice(5).replace(/^ /, ""));
        }
        if (data.length) yield { kind, data: JSON.parse(data.join("\n")) };
      }
      if (buffer.length > 2 * 1024 * 1024) throw new RangeError("Oversized SSE frame");
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}
