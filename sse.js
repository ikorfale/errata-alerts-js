// Read one fetch response. The caller owns reconnection and the last committed ID.
export async function readSSE(body, { onEvent, onRetry, onId, onBytes, signal }) {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let partial = '';
  let afterCR = false;
  let type = '';
  let data = [];
  let id;

  function processLine(line) {
    if (!line) {
      // Even an ID-only block updates the resume cursor. A truncated block must not.
      if (id !== undefined) onId?.(id);
      if (data.length && !signal?.aborted) {
        onEvent({ type: type || 'message', data: data.join('\n'), id });
      }
      type = '';
      data = [];
      id = undefined;
      return;
    }
    if (line[0] === ':') return;

    const colon = line.indexOf(':');
    const field = colon < 0 ? line : line.slice(0, colon);
    let value = colon < 0 ? '' : line.slice(colon + 1);
    if (value[0] === ' ') value = value.slice(1);

    switch (field) {
      case 'event':
        type = value;
        break;
      case 'data':
        data.push(value);
        break;
      case 'id':
        if (!value.includes('\0')) id = value;
        break;
      case 'retry':
        if (/^\d+$/.test(value) && Number.isSafeInteger(Number(value))) {
          onRetry?.(Number(value));
        }
        break;
    }
  }

  // Cancel a pending read even when the body was created independently of fetch.
  const abort = () => reader.cancel(signal.reason).catch(() => {});
  signal?.addEventListener('abort', abort, { once: true });
  try {
    signal?.throwIfAborted();
    while (true) {
      const { done, value } = await reader.read();
      signal?.throwIfAborted();
      if (done) return; // Only a blank line can dispatch an event.
      if (!value.byteLength) continue;
      onBytes?.();

      // TextDecoder strips the initial BOM and carries split UTF-8 characters.
      let text = decoder.decode(value, { stream: true });
      if (!text) continue;
      // Process CR immediately, but consume its optional LF across chunk boundaries.
      if (afterCR && text.startsWith('\n')) text = text.slice(1);
      afterCR = text.endsWith('\r');
      const lines = text.split(/\r\n?|\n/);
      lines[0] = partial + lines[0];
      partial = lines.pop();
      for (const line of lines) {
        signal?.throwIfAborted();
        processLine(line);
      }
    }
  } catch (error) {
    // Callback failures must also close the connection. Preserve the original error.
    reader.cancel(error).catch(() => {});
    throw error;
  } finally {
    signal?.removeEventListener('abort', abort);
    reader.releaseLock();
  }
}
