/**
 * The overlay of a pose still read out for assistive tech: the angles with their values, the
 * level lines, the arrows and the marked points, in drawing order ("Left elbow angle 170°. Line
 * at shoulder height. Arrow out at the left hand. Marked: left wrist."). Numbers are isolated.
 */
import type { StillShape } from './overlay'
import { partName, stillStrings } from './strings'

type Describe = (typeof stillStrings)['en']['describe']

const sentence = (s: string) => s.charAt(0).toUpperCase() + s.slice(1)

export function describeStill(shapes: readonly StillShape[], d: Describe): string {
  const out: string[] = []
  for (const s of shapes) if (s.kind === 'angle') out.push(d.angle(partName(d, s.joint), s.degrees))
  const levels = new Set<string>()
  for (const s of shapes)
    if (s.kind === 'level' && !levels.has(s.at)) {
      levels.add(s.at)
      out.push(d.level[s.at])
    }
  for (const s of shapes) if (s.kind === 'arrow' || s.kind === 'depth') out.push(d.arrow(d.dir[s.dir], partName(d, s.joint)))
  const rings = shapes.filter((s) => s.kind === 'ring').map((s) => partName(d, s.name))
  if (rings.length) out.push(d.marked(rings.join(', ')))
  return out.map((s) => `${sentence(s)}.`).join(' ')
}
