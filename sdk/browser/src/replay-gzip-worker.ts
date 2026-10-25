globalThis.onmessage = async (event: MessageEvent<string>) => {
  try {
    const stream = new Blob([event.data]).stream().pipeThrough(new CompressionStream("gzip"));
    const bytes = await new Response(stream).arrayBuffer();
    globalThis.postMessage(bytes, { transfer: [bytes] });
  } catch { globalThis.postMessage(null); }
};
