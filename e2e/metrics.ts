// Minimal OTLP/protobuf receiver: only cumulative replay Sum data points.
// Keep the real exporter and its byte counters on the measured path.
export const replayMetrics: Record<string, number> = {};
export function fields(bytes: Buffer): Map<number, Array<Buffer | bigint>> {
  let pos = 0;
  const out = new Map<number, Array<Buffer | bigint>>();
  function variable(): bigint {
    let n = 0n, shift = 0n;
    for (;;) { const b = bytes[pos++]!; n |= BigInt(b & 127) << shift; if (!(b & 128)) return n; shift += 7n; }
  }
  while (pos < bytes.length) {
    const tag = Number(variable()), field = tag >>> 3, wire = tag & 7;
    let value: Buffer | bigint;
    if (wire === 0) value = variable();
    else if (wire === 2) { const size = Number(variable()); value = bytes.subarray(pos, pos + size); pos += size; }
    else if (wire === 1 || wire === 5) { const size = wire === 1 ? 8 : 4; value = bytes.subarray(pos, pos + size); pos += size; }
    else throw new Error(`unsupported protobuf wire ${wire}`);
    out.set(field, [...out.get(field) ?? [], value]);
  }
  return out;
}
export function messages(bytes: Buffer, field: number): Buffer[] {
  return (fields(bytes).get(field) ?? []).filter((v): v is Buffer => Buffer.isBuffer(v));
}
export function receiveMetrics(body: Buffer) {
  for (const resource of messages(body, 1)) for (const scope of messages(resource, 2)) for (const metric of messages(scope, 2)) {
    const name = messages(metric, 1)[0]?.toString() ?? "";
    if (!name.startsWith("turmeric.replay.bytes_")) continue;
    let total = 0;
    for (const sum of messages(metric, 7)) for (const point of messages(sum, 1)) {
      const int = messages(point, 6)[0], double = messages(point, 4)[0];
      total += int ? Number(int.readBigInt64LE()) : double ? double.readDoubleLE() : 0;
    }
    replayMetrics[name] = total;
  }
}
