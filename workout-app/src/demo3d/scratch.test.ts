// @vitest-environment node
import { test } from 'vitest'
import { listClips } from './clips/registry'
import { validateClip, formatReport } from './rig/validate'
import { evaluateClip } from './clips/evaluate'
const f = (v: readonly number[]) => v.map((x) => x.toFixed(3)).join(',')
test('scratch', () => {
  for (const c of listClips()) {
    console.log(formatReport(validateClip(c)))
    for (const t of [0, 0.3]) {
      const e = evaluateClip(c, t)
      const j = e.solved.joints
      const a = e.solved.angles
      console.log(' t', t, 'sh', f(j.lShoulder), 'el', f(j.lElbow), 'grip', f(j.lGrip), 'knee', f(j.lKnee), 'ang', a.lElbow.toFixed(0), a.lKnee.toFixed(0), a.lForearmTwist.toFixed(0), a.lAnkle.toFixed(0))
    }
  }
})
