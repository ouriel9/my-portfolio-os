/** Short, URL-safe, collision-resistant id (≈ 71 bits). */
export function uid(): string {
  const bytes = new Uint8Array(12)
  crypto.getRandomValues(bytes)
  const alphabet = '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ'
  let out = ''
  for (const b of bytes) out += alphabet[b % 62]
  return out
}
