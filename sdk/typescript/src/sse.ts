/**
 * A parsed Server-Sent Events (SSE) message block.
 * @internal
 */
export interface SSEMessage {
  event?: string;
  data: string;
}

/**
 * Parses a Web `ReadableStream<Uint8Array>` containing `text/event-stream` data
 * into discrete SSE messages. Handles arbitrarily fragmented chunks, UTF-8
 * multi-byte boundaries, `\r\n` / `\n` line endings, comment lines, and
 * multi-line `data:` payloads.
 * @internal
 */
export async function* parseSSE(
  body: ReadableStream<Uint8Array>,
  signal?: AbortSignal,
): AsyncGenerator<SSEMessage, void, undefined> {
  const reader = body.getReader();
  const decoder = new TextDecoder('utf-8');

  let buffer = '';
  let currentEvent: string | undefined;
  let dataLines: string[] = [];

  const onAbort = () => {
    void reader.cancel().catch(() => {});
  };
  signal?.addEventListener('abort', onAbort, { once: true });

  try {
    while (true) {
      if (signal?.aborted) {
        return;
      }

      const { done, value } = await reader.read();
      if (done) {
        break;
      }

      buffer += decoder.decode(value, { stream: true });

      let newlineIdx = buffer.indexOf('\n');
      while (newlineIdx !== -1) {
        let line = buffer.slice(0, newlineIdx);
        buffer = buffer.slice(newlineIdx + 1);

        if (line.endsWith('\r')) {
          line = line.slice(0, -1);
        }

        if (line === '') {
          // Blank line dispatches the accumulated event block
          if (dataLines.length > 0) {
            const msg: SSEMessage = { data: dataLines.join('\n') };
            if (currentEvent !== undefined) {
              msg.event = currentEvent;
            }
            currentEvent = undefined;
            dataLines = [];
            yield msg;
          } else {
            currentEvent = undefined;
          }
        } else if (line.startsWith(':')) {
          // SSE comment / keepalive — ignore
        } else if (line.startsWith('data:')) {
          const payload = line.slice('data:'.length);
          dataLines.push(payload.startsWith(' ') ? payload.slice(1) : payload);
        } else if (line.startsWith('event:')) {
          currentEvent = line.slice('event:'.length).trim();
        }
        // Ignore unknown fields (id:, retry:, etc.)

        newlineIdx = buffer.indexOf('\n');
      }
    }

    // Flush any remaining buffered bytes at EOF
    const trailing = decoder.decode();
    if (trailing) {
      buffer += trailing;
    }
    if (buffer.length > 0) {
      const line = buffer.endsWith('\r') ? buffer.slice(0, -1) : buffer;
      if (line.startsWith('data:')) {
        const payload = line.slice('data:'.length);
        dataLines.push(payload.startsWith(' ') ? payload.slice(1) : payload);
      }
    }
    if (dataLines.length > 0) {
      const msg: SSEMessage = { data: dataLines.join('\n') };
      if (currentEvent !== undefined) {
        msg.event = currentEvent;
      }
      yield msg;
    }
  } finally {
    signal?.removeEventListener('abort', onAbort);
    try {
      await reader.cancel();
    } catch {
      // Ignore cancel errors on already-closed streams
    }
    reader.releaseLock();
  }
}
