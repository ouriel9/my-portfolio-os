/**
 * Largest-Triangle-Three-Buckets downsampling (Steinarsson 2013). Keeps the visual
 * shape of a long series (peaks, troughs) with far fewer points. Returns the indices
 * of the kept points, always including the first and the last.
 */
export function lttbIndices(points: ReadonlyArray<{ x: number; y: number }>, threshold: number): number[] {
  const n = points.length
  if (threshold >= n || threshold <= 2) {
    if (threshold <= 2 && n > 2) return [0, n - 1]
    return points.map((_, i) => i)
  }
  const out: number[] = [0]
  const every = (n - 2) / (threshold - 2)
  let a = 0
  for (let i = 0; i < threshold - 2; i++) {
    // Average of the next bucket (the third triangle vertex).
    const nextStart = Math.floor((i + 1) * every) + 1
    const nextEnd = Math.min(Math.floor((i + 2) * every) + 1, n)
    let avgX = 0
    let avgY = 0
    const len = Math.max(1, nextEnd - nextStart)
    for (let j = nextStart; j < nextEnd; j++) {
      avgX += points[j].x
      avgY += points[j].y
    }
    avgX /= len
    avgY /= len
    // Pick the point in this bucket with the largest triangle against a and the average.
    const start = Math.floor(i * every) + 1
    const end = Math.floor((i + 1) * every) + 1
    const ax = points[a].x
    const ay = points[a].y
    let best = start
    let bestArea = -1
    for (let j = start; j < end; j++) {
      const area = Math.abs((ax - avgX) * (points[j].y - ay) - (ax - points[j].x) * (avgY - ay))
      if (area > bestArea) {
        bestArea = area
        best = j
      }
    }
    out.push(best)
    a = best
  }
  out.push(n - 1)
  return out
}

/**
 * Downsample to about `threshold` points while always keeping the indices in `keep`
 * (e.g. PR points, which must never disappear from a chart).
 */
export function downsample<T extends { x: number; y: number }>(points: T[], threshold: number, keep: (p: T, i: number) => boolean = () => false): T[] {
  if (points.length <= threshold) return points
  const idx = new Set(lttbIndices(points, threshold))
  points.forEach((p, i) => {
    if (keep(p, i)) idx.add(i)
  })
  return [...idx].sort((a, b) => a - b).map((i) => points[i])
}
