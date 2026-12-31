type Read = (start: number, end: number) => Promise<ArrayBuffer>;
type Request = {
  start: number;
  end: number;
  resolve: (bytes: ArrayBuffer) => void;
  reject: (error: unknown) => void;
};

// One queue per file handle. Only requests already issued by the scanner
// participate, so we need neither the footer nor a prediction of future reads.
export function batchRanges(read: Read): Read {
  let pending: Request[] = [];

  async function send(group: Request[], start: number, end: number) {
    try {
      const bytes = await read(start, end);
      for (const item of group)
        item.resolve(
          group.length === 1 ? bytes : bytes.slice(item.start - start, item.end - start),
        );
    } catch (error) {
      for (const item of group) item.reject(error);
    }
  }

  function flush() {
    const requests = pending.sort((a, b) => a.start - b.start);
    pending = [];
    for (let i = 0; i < requests.length;) {
      const first = requests[i++];
      const group = [first];
      const start = first.start;
      let end = first.end;
      let useful = end - start;
      while (i < requests.length) {
        const next = requests[i];
        const gap = next.start - end;
        const size = next.end - next.start;
        const span = next.end - start;
        if (gap < 0 || gap > 32 * 1024 || span > 2 * 1024 * 1024 || span > 3 * (useful + size))
          break;
        group.push(next);
        useful += size;
        end = next.end;
        i++;
      }
      send(group, start, end);
    }
  }

  return (start, end) =>
    new Promise((resolve, reject) => {
      pending.push({ start, end, resolve, reject });
      if (pending.length === 1) queueMicrotask(flush);
    });
}
