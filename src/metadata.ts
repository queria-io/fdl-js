export type MetadataStore = {
  id?: string;
  text(key: string): Promise<string | null>;
  size(key: string): Promise<number | null>;
  range(key: string, offset: number, length: number): Promise<ArrayBuffer>;
};

const TTL = 30_000;
const MAX_ENTRY = 256 * 1024;
const MAX_ENTRIES = 16;
type Entry = { expires: number; body: string | ArrayBuffer };

// Scope each cache to one access policy. Never cache the release list, package
// manifest, deletion vectors, Parquet, failed responses or in-flight I/O.
export function metadataCache({ parallel = true } = {}) {
  const cache = new Map<string, Entry>();
  function get(key: string) {
    const entry = cache.get(key);
    if (entry && entry.expires > Date.now()) return entry.body;
    cache.delete(key);
    return undefined;
  }
  function put(key: string, body: Entry["body"]) {
    const size = typeof body === "string" ? body.length * 2 : body.byteLength;
    if (!size || size > MAX_ENTRY || key.length > 4096) return;
    if (cache.size >= MAX_ENTRIES) {
      const oldest = cache.keys().next().value;
      if (oldest !== undefined) cache.delete(oldest);
    }
    cache.set(key, { body, expires: Date.now() + TTL });
  }
  return (store: MetadataStore): MetadataStore => {
    if (!store.id) return store;
    const prefix = store.id + "\n";
    const avro = /^catalog\/(?:shared\/)?[a-f0-9-]+\/.+\.avro$/i;
    // Icebird asks for size before reading the entire manifest list. Keep
    // that exact buffer for the matching range even if the shared cache evicts it.
    const pending = new Map<string, ArrayBuffer>();
    // Only predict the simple static layout emitted by FDL. The catalog and
    // manifest list still decide which files Icebird actually consumes.
    const probes = new Map<string, Promise<ArrayBuffer | undefined>>();
    function prefetch(key: string) {
      if (probes.has(key) || get(prefix + key) !== undefined) return;
      // A different layout may have no such object. A failed prediction
      // must never reject an unrelated request or enter the shared cache.
      probes.set(
        key,
        store.range(key, 0, MAX_ENTRY + 1).catch(() => undefined),
      );
    }
    return {
      id: store.id,
      async text(key) {
        if (!/^rest\/[a-f0-9-]+\/v1\/namespaces\/[^/]+\/tables\/[^/]+$/i.test(key))
          return store.text(key);
        const id = prefix + key;
        const hit = get(id);
        if (typeof hit === "string") return hit;
        const parts = /^rest\/([a-f0-9-]+)\/v1\/namespaces\/([\w-]+)\/tables\/([\w-]+)$/i.exec(key);
        if (parallel && parts) {
          const dir = `catalog/${parts[1]}/${parts[2]}.${parts[3]}/metadata/`;
          prefetch(dir + "snap-1.avro");
          prefetch(dir + "data.avro");
        }
        const body = await store.text(key);
        if (body) put(id, body);
        return body;
      },
      async size(key) {
        if (!avro.test(key)) return store.size(key);
        const id = prefix + key;
        const hit = get(id);
        // HTTP ranges stop at EOF. A full probe is ambiguous, so use
        // the ordinary size check for larger lists.
        const body =
          hit instanceof ArrayBuffer
            ? hit
            : ((await probes.get(key)) ?? (await store.range(key, 0, MAX_ENTRY + 1)));
        probes.delete(key);
        if (body.byteLength > MAX_ENTRY) return store.size(key);
        pending.set(key, body);
        if (!hit) put(id, body);
        return body.byteLength;
      },
      async range(key, offset, length) {
        if (!avro.test(key) || offset !== 0) return store.range(key, offset, length);
        const id = prefix + key;
        const hit = pending.get(key) ?? get(id);
        pending.delete(key);
        if (hit instanceof ArrayBuffer && hit.byteLength === length) return hit.slice(0);
        const probe = await probes.get(key);
        probes.delete(key);
        if (probe?.byteLength === length) {
          if (length <= MAX_ENTRY) put(id, probe.slice(0));
          return probe;
        }
        if (probe?.byteLength === MAX_ENTRY + 1 && length > probe.byteLength) {
          const tail = await store.range(key, probe.byteLength, length - probe.byteLength);
          if (tail.byteLength + probe.byteLength !== length) throw new Error("Incomplete manifest");
          const whole = new Uint8Array(length);
          whole.set(new Uint8Array(probe));
          whole.set(new Uint8Array(tail), probe.byteLength);
          return whole.buffer;
        }
        const body = await store.range(key, offset, length);
        if (length <= MAX_ENTRY && body.byteLength === length) put(id, body.slice(0));
        return body;
      },
    };
  };
}
