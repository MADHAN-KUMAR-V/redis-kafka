const SEED = 0x9747b28c;
const M = 0x5bd1e995;
const R = 24;

export const murmur2 = (key: string): number => {
  const data = Buffer.from(key, "utf8");
  const length = data.length;

  let h = SEED ^ length;
  const length4 = Math.floor(length / 4);

  for (let i = 0; i < length4; i++) {
    const i4 = i * 4;
    let k =
      ((data[i4] ?? 0) & 0xff) +
      (((data[i4 + 1] ?? 0) & 0xff) << 8) +
      (((data[i4 + 2] ?? 0) & 0xff) << 16) +
      (((data[i4 + 3] ?? 0) & 0xff) << 24);

    k = Math.imul(k, M);
    k ^= k >>> R;
    k = Math.imul(k, M);

    h = Math.imul(h, M);
    h ^= k;
  }

  const remaining = length % 4;
  const offset = length - remaining;

  if (remaining === 3) h ^= ((data[offset + 2] ?? 0) & 0xff) << 16;
  if (remaining >= 2) h ^= ((data[offset + 1] ?? 0) & 0xff) << 8;
  if (remaining >= 1) {
    h ^= (data[offset] ?? 0) & 0xff;
    h = Math.imul(h, M);
  }

  h ^= h >>> 13;
  h = Math.imul(h, M);
  h ^= h >>> 15;

  return h & 0x7fffffff;
};