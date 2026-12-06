/**
 * Seated incline hammer curl (65° backrest): same bench set-up (seat at its
 * lowest, back reclined ~25° from vertical, back / shoulders / head on the
 * pad), vertical upper arms and elbow-only arc as the seated incline dumbbell
 * curl (see `makeSeatedCurl`), with a neutral grip held the whole time —
 * palms facing in, thumbs forward at the bottom and up / a little back at the
 * top, handles front-to-back. The forearms never rotate.
 */
import { makeSeatedCurl } from './seated-dumbbell-curl'

export const seatedHammerCurl = makeSeatedCurl({
  id: 'seated-hammer-curl',
  title: 'Seated incline hammer curl (65°)',
  pronation: [2, 2],
  abduct: [10, 8],
  rotate: [-12, -8],
  elbowTop: 132,
  muscles: { primary: ['brachialis', 'forearms'], secondary: ['biceps'] },
  camera: { azimuthDeg: 60, elevationDeg: 8, zoom: 1.02 },
})
