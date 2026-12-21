// SHA-256 content hashing (Web Crypto: same code in browsers and Node 20+)
const enc = new TextEncoder();

export async function sha256(content) {
  const bytes = typeof content === 'string' ? enc.encode(content) : content;
  const digest = await globalThis.crypto.subtle.digest('SHA-256', bytes);
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, '0')).join('');
}

// Stable JSON (sorted keys) so the same object always hashes the same
export function stableJson(value) {
  if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`;
  if (value && typeof value === 'object') {
    return `{${Object.keys(value).sort().map((k) => `${JSON.stringify(k)}:${stableJson(value[k])}`).join(',')}}`;
  }
  return JSON.stringify(value);
}
