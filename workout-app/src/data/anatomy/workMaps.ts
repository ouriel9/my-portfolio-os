/**
 * One regional work map per library exercise and set-up (V3-SPEC §8.2-§8.4, [reg §5-§6]).
 *
 * Transcribed from [reg §5] (the 44 default maps) and [reg §6] (the variants), with three kinds of
 * deliberate differences, each listed in `docs/v3-research/derived-lists.md`:
 * 1. grades changed by the build pass's source spot-check (`sources.ts` `recheck`);
 * 2. where [reg §5] and the change list of V3-SPEC §8.4 disagree and the level rests on C or D
 *    evidence only, the level that keeps today's primary / secondary list (marked `align` below);
 * 3. splits inside one muscle that rest on reasoning only are graded C, so the renderer draws the
 *    muscle uniform unless `showReasoningSplits` is on (§8.2 rule 1, §17 decision 26).
 *
 * What V3-SPEC §8.3 shows strongly is encoded at A or B; everything else is C (or D). Muscles
 * outside the phase-3 P1 groups (chest, deltoids, triceps, quadriceps) are mostly drawn at muscle
 * level, because the evidence does not split them.
 *
 * Codes ('PecC') are `regions.ts` codes; a few group shorthands keep the rows readable.
 */
import type { LocalizedText } from '@/core/types'
import { regionByCode, type RegionCode, type RegionId } from './regions'
import type { SourceKey } from './sources'
import type { AlongSplit, Basis, Evidence, PeakAt, RegionWork, RegionalWorkMap, WorkSide } from './workMap'
import { clipVariantOf } from './clipVariants'

const GROUPS = {
  Vasti: ['VL', 'VM', 'VI'],
  Tri: ['TriLong', 'TriLat', 'TriMed'],
  Bic: ['BicL', 'BicS'],
  Gas: ['GasM', 'GasL'],
  RA: ['RAu', 'RAl'],
  Lat: ['LatU', 'LatM', 'LatL'],
  PostCuff: ['Infra', 'TMin'],
} as const satisfies Record<string, readonly RegionCode[]>

type Code = RegionCode | keyof typeof GROUPS

interface Opts {
  ev: Evidence
  basis: Basis[]
  src?: SourceKey[]
  contested?: boolean
  iso?: boolean
  peak?: PeakAt
  along?: AlongSplit
  alongEv?: Evidence
  side?: WorkSide
  note?: LocalizedText
}

const expand = (codes: readonly Code[]): RegionId[] =>
  codes.flatMap((c) => (c in GROUPS ? GROUPS[c as keyof typeof GROUPS] : [c as RegionCode])).map(
    (c) => regionByCode(c).id as RegionId,
  )

/** Regions at one level with one grade. */
function r(codes: readonly Code[], work: 1 | 2 | 3, o: Opts): RegionWork[] {
  return expand(codes).map((region) => {
    const w: RegionWork = { region, work, evidence: o.ev, basis: [...o.basis], sources: [...(o.src ?? [])] }
    if (o.along) w.along = { ...o.along }
    if (o.alongEv) w.alongEvidence = o.alongEv
    if (o.iso) w.mode = 'isometric'
    if (o.peak) w.peakAt = o.peak
    if (o.contested) w.contested = true
    if (o.side) w.side = o.side
    if (o.note) w.note = o.note
    return w
  })
}

/** Mechanics-only regions (grade C, no study): fibre direction, moment arm. */
const c = (codes: readonly Code[], work: 1 | 2 | 3, o: Partial<Opts> = {}) =>
  r(codes, work, { ev: 'C', basis: ['moment-arm'], ...o })

/** Isometric stabilisers or holds (grip, bracing, spinal hold), grade C unless given. */
const iso = (codes: readonly Code[], work: 1 | 2 | 3, o: Partial<Opts> = {}) =>
  r(codes, work, { ev: 'C', basis: ['moment-arm'], ...o, iso: true })

function map(
  exerciseId: string,
  variant: string,
  evidence: Evidence,
  parts: RegionWork[][],
  extra: { contested?: boolean; note?: LocalizedText } = {},
): RegionalWorkMap {
  const m: RegionalWorkMap = { exerciseId, variant, evidence, regions: parts.flat() }
  if (extra.contested) m.contested = true
  if (extra.note) m.note = extra.note
  return m
}

/** A technique variant: the base map with some regions replaced, added or removed ([reg §6]). */
function variantOf(
  base: RegionalWorkMap,
  variant: string,
  evidence: Evidence,
  change: { set?: RegionWork[][]; remove?: readonly Code[]; contested?: boolean; note?: LocalizedText },
): RegionalWorkMap {
  const set = (change.set ?? []).flat()
  const removed = new Set(expand(change.remove ?? []))
  const replaced = new Set(set.map((w) => `${w.region}|${w.side ?? 'both'}`))
  const regions = [
    ...base.regions.filter((w) => !removed.has(w.region) && !replaced.has(`${w.region}|${w.side ?? 'both'}`)),
    ...set,
  ]
  const m: RegionalWorkMap = { exerciseId: base.exerciseId, variant, evidence, regions }
  if (change.contested) m.contested = true
  if (change.note ?? base.note) m.note = change.note ?? base.note
  return m
}

// ── Notes (he first, D14: impersonal; no numbers that read as percentages)
const N = {
  legExtRF: {
    he: 'התרגיל הנפוץ היחיד שהוכח שמגדיל את הישר הירכי. מושב נוטה לאחור מגדיל אותו עוד יותר.',
    en: 'The only common exercise shown to grow the rectus femoris. A reclined seat grows it even more.',
    fr: 'Seul exercice courant dont l’effet sur le volume du droit fémoral soit démontré. Avec le dossier incliné vers l’arrière, le gain est encore plus grand.',
  },
  squatRF: {
    he: 'בסקוואט גדלו הרחבים, העכוז הגדול והמקרבים; הישר הירכי וההמסטרינג גדלו מעט או בכלל לא. במחקר קצר אחד נראתה עלייה קטנה גם בישר הירכי.',
    en: 'Squats grew the vasti, glutes and adductors; the rectus femoris and the hamstrings little or not at all. One short trial saw a small rectus femoris gain.',
    fr: 'Le squat a développé les vastes, le grand fessier et les adducteurs ; le droit fémoral et les ischio-jambiers, peu ou pas du tout. Un essai court a relevé un léger gain du droit fémoral.',
  },
  legPressRF: {
    he: 'לחיצת רגליים הגדילה את הרחבים כמו פשיטת ברכיים, אבל כמעט לא הגדילה את הישר הירכי.',
    en: 'The leg press grew the vasti like the leg extension but barely grew the rectus femoris.',
    fr: 'La presse à cuisses a développé les vastes comme l’extension des jambes, mais à peine le droit fémoral.',
  },
  legPressHip: {
    he: 'הגדילה של העכוז והמקרבים בלחיצת רגליים נראתה רק בסיכום משני של המחקר.',
    en: 'Glute and adductor growth from the leg press was seen only in a summary of the trial.',
    fr: 'Le développement des fessiers et des adducteurs à la presse à cuisses n’a été observé que dans un résumé de l’essai.',
  },
  inclinePecC: {
    he: 'לחיצה בשיפוע חיובי מעבירה עבודה לחלק הבריחי. הזווית הטובה ביותר לא הוכרעה: כ‑30° במחקר אחד וכ‑43° באחר.',
    en: 'Incline pressing shifts work to the clavicular part. The best angle is unsettled: about 30° in one study, about 43° in another.',
    fr: 'Le développé incliné reporte le travail sur le faisceau claviculaire. Le meilleur angle reste débattu : environ 30° dans une étude, environ 43° dans une autre.',
  },
  flatPecS: {
    he: 'לחיצה על ספסל שטוח מעדיפה את חלק עצם החזה והצלעות; החלק הבריחי עובד פחות מאשר בשיפוע חיובי.',
    en: 'Flat pressing favours the sternocostal part; the clavicular part works less than on an incline.',
    fr: 'Le développé couché sollicite surtout le faisceau sterno-costal ; le faisceau claviculaire y travaille moins qu’au développé incliné.',
  },
  decline: {
    he: '"חזה תחתון" נשען על כיוון הסיבים; מחקרי הלחיצה בשיפוע שלילי חלוקים, ואין מחקר גדילה.',
    en: '"Lower chest" rests on fibre direction; studies of the decline press disagree, and no growth study exists.',
    fr: 'Le « bas des pectoraux » repose sur l’orientation des fibres ; les études du développé décliné divergent, et il n’existe aucune étude d’hypertrophie.',
  },
  fibreOnly: {
    he: '"חזה תחתון" כאן נשען על כיוון הסיבים בלבד.',
    en: '"Lower chest" here rests on fibre direction only.',
    fr: 'Ici, le « bas des pectoraux » repose uniquement sur l’orientation des fibres.',
  },
  pecDeck: {
    he: 'במחקר של 12 שבועות שני החלקים גדלו בערך באותה מידה; הרמה הנמוכה של החלק הבריחי היא הסקה בלבד.',
    en: 'In a 12-week trial both parts grew about equally; the lower clavicular level is reasoning only.',
    fr: 'Dans un essai de 12 semaines, les deux faisceaux se sont développés à peu près autant ; le niveau plus faible du faisceau claviculaire n’est qu’une déduction.',
  },
  overheadTri: {
    he: 'עבודה מעל הראש הגדילה את שלושת הראשים יותר מפשיטה כלפי מטה, ואת הראש הארוך יותר מכולם.',
    en: 'Overhead work grew all three heads more than pushdowns, the long head most.',
    fr: 'Le travail au-dessus de la tête a davantage développé les trois chefs que l’extension à la poulie haute, et le chef long plus que les deux autres.',
  },
  pushdownLong: {
    he: 'באותו מחקר הראש הארוך גדל היטב גם כשהזרועות לצד הגוף; הרמה הנמוכה שלו כאן היא הסקה מאורך השריר.',
    en: 'In the same study the long head still grew well with the arms at the sides; its lower level here is muscle-length reasoning.',
    fr: 'Dans la même étude, le chef long s’est tout de même bien développé bras le long du corps ; son niveau plus faible ici découle d’un raisonnement sur la longueur du muscle.',
  },
  skull: {
    he: 'הסקה מהמחקר על עבודה מעל הראש: הראש הארוך נמצא כאן במתיחה בינונית.',
    en: 'Extrapolated from the overhead study: the long head is moderately stretched here.',
    fr: 'Extrapolation de l’étude sur le travail au-dessus de la tête : le chef long est ici modérément étiré.',
  },
  inclineCurl: {
    he: 'כפיפה בשיפוע הגדילה את כופפי המרפק בחלק העליון (הקרוב לכתף) יותר מכפיפה בספסל כומר.',
    en: 'Incline curls grew the upper (proximal) elbow flexors more than preacher curls.',
    fr: 'Le curl incliné a davantage développé la partie haute (proximale) des fléchisseurs du coude que le curl au pupitre.',
  },
  preacher: {
    he: 'כפיפה בספסל כומר הגדילה את כופפי המרפק בחלק התחתון (הקרוב למרפק) יותר מכפיפה בשיפוע.',
    en: 'Preacher curls grew the lower (distal) elbow flexors more than incline curls.',
    fr: 'Le curl au pupitre a davantage développé la partie basse (distale) des fléchisseurs du coude que le curl incliné.',
  },
  bicHeads: {
    he: 'החלוקה בין שני הראשים היא הסקה בלבד; המחקרים מדדו את כל כופפי המרפק יחד.',
    en: 'The split between the two heads is reasoning only; the studies measured all elbow flexors together.',
    fr: 'La répartition entre les deux chefs n’est qu’une déduction ; les études ont mesuré l’ensemble des fléchisseurs du coude.',
  },
  hammer: {
    he: 'החלק של הזרועי-חישורי השתנה רק באחיזה שכף היד פונה בה למטה, ולא בין אחיזה ניטרלית לאחיזה שכף היד פונה בה למעלה.',
    en: 'The brachioradialis share changed only with a palms-down grip, not between neutral and palms-up.',
    fr: 'La part du brachio-radial n’a varié qu’en pronation, pas entre la prise neutre et la supination.',
  },
  seatedCurl: {
    he: 'כפיפה בישיבה הגדילה את שרירי ההמסטרינג הדו-מפרקיים יותר מכפיפה בשכיבה.',
    en: 'Seated curls grew the two-joint hamstrings more than lying curls.',
    fr: 'Le leg curl assis a davantage développé les ischio-jambiers bi-articulaires que le leg curl allongé.',
  },
  lyingCurl: {
    he: 'כשהירך ישרה, שרירי ההמסטרינג הדו-מפרקיים קצרים יותר וגדלו פחות מאשר בכפיפה בישיבה.',
    en: 'With the hip straight the two-joint hamstrings are shorter and grew less than in the seated curl.',
    fr: 'Hanche en extension, les ischio-jambiers bi-articulaires sont plus courts et se sont moins développés qu’au leg curl assis.',
  },
  stAlong: {
    he: 'פחות פעילות בחלק התחתון של החצי-גידי בכפיפות ברכיים (מחקר EMG אחד).',
    en: 'Less activity in the lower semitendinosus in leg curls (one EMG study).',
    fr: 'Activité moindre dans la partie basse du semi-tendineux au leg curl (une étude EMG).',
  },
  calf: {
    he: 'עם ברכיים ישרות התאומים גדלו הרבה יותר מאשר בהרמות עקבים בישיבה; הסוליאוס גדל בערך באותה מידה.',
    en: 'With straight knees the gastrocnemius grew far more than in seated calf raises; the soleus grew about the same.',
    fr: 'Genoux tendus, les gastrocnémiens se sont bien plus développés qu’aux extensions des mollets assis ; le soléaire, à peu près autant.',
  },
  abduction: {
    he: 'הרחקת ירך הגדילה בעיקר את החלק העליון של העכוז הגדול, ופשיטת ירך את החלק התחתון. המחקר השתמש בכבל בעמידה, לא במכונה בישיבה.',
    en: 'Hip abduction grew the upper gluteus maximus most, hip extension the lower part. The study used a standing cable, not a seated machine.',
    fr: 'L’abduction de hanche a surtout développé la partie supérieure du grand fessier, l’extension de hanche sa partie inférieure. L’étude portait sur un exercice à la poulie debout, pas sur une machine assise.',
  },
  backExtBF: {
    he: 'פשיטת ירך ב‑45° עם משקל הגדילה את הראש הארוך של הדו-ראשי של הירך יותר מכפיפה נורדית.',
    en: 'Loaded 45° hip extension grew the long head of the biceps femoris more than the Nordic curl.',
    fr: 'L’extension de hanche lestée à 45° a davantage développé le chef long du biceps fémoral que le curl nordique.',
  },
  rdlSM: {
    he: 'בדדליפט ברגליים ישרות החצי-קרומי גדל יותר, במחקר אחד.',
    en: 'Stiff-leg deadlifts favoured the semimembranosus in one trial.',
    fr: 'Dans un essai, le soulevé de terre jambes tendues a surtout développé le semi-membraneux.',
  },
  deadlift: {
    he: 'מחקרי EMG חלוקים אם זוקפי הגו או ההמסטרינג מובילים.',
    en: 'EMG studies disagree on whether the erectors or the hamstrings lead.',
    fr: 'Les études EMG ne s’accordent pas sur le moteur principal : érecteurs du rachis ou ischio-jambiers.',
  },
  lats: {
    he: 'אין מחקר שמפריד בין החלק העליון לחלק התחתון של הרחב הגבי; החלוקה נשענת על כיוון הסיבים.',
    en: 'No study separates the upper and lower lats; the split follows fibre direction.',
    fr: 'Aucune étude ne distingue les parties haute et basse du grand dorsal ; la répartition suit l’orientation des fibres.',
  },
  abs: {
    he: 'בטן עליונה מול תחתונה: מחקר אימון אחד לא מצא הבדל אזורי.',
    en: 'Upper versus lower abs: one training study found no regional difference.',
    fr: 'Haut ou bas des abdominaux : une étude d’entraînement n’a trouvé aucune différence entre les régions.',
  },
  lateralFront: {
    he: 'הפעילות של הכתף הקדמית בהרחקה לצדדים אינה גבוהה מזו שבלחיצת חזה.',
    en: 'Front delt activity in lateral raises is no higher than in the bench press.',
    fr: 'Aux élévations latérales, l’activité du deltoïde antérieur n’est pas plus élevée qu’au développé couché.',
  },
  facePull: {
    he: 'אין מחקר על פייס פול עצמו; הרמות נלקחו מתרגילים דומים. השכמות נשארות קדימה, ולכן שרירי השכמה רק מחזיקים אותה.',
    en: 'No study of the face pull itself; the levels come from similar exercises. The shoulder blades stay forward, so the muscles between them only hold.',
    fr: 'Aucune étude ne porte sur le face pull lui-même ; les niveaux viennent d’exercices proches. Les omoplates restent en avant, si bien que les muscles situés entre elles ne font que les maintenir.',
  },
  rearDelt: {
    he: 'השכמות נשארות קדימה לכל הסט: הכתף האחורית עושה את התנועה, ושרירי השכמה רק מחזיקים אותה.',
    en: 'The shoulder blades stay forward all set: the rear delt does the movement, the muscles between the blades only hold.',
    fr: 'Les omoplates restent en avant pendant toute la série : le deltoïde postérieur produit le mouvement, les muscles situés entre les omoplates ne font que les maintenir.',
  },
  hlrRF: {
    he: 'עובד כאן ככופף ירך, לא כפושט ברך.',
    en: 'Works here as a hip flexor, not as a knee extender.',
    fr: 'Travaille ici comme fléchisseur de hanche, pas comme extenseur du genou.',
  },
  bssRF: {
    he: 'ברגל האחורית הוא נמתח, ולא עובד תחת עומס.',
    en: 'In the rear leg it is stretched, not loaded.',
    fr: 'Sur la jambe arrière, il est étiré sans être mis en charge.',
  },
  hipThrust: {
    he: 'היפ תראסט וסקוואט הגדילו את העכוז באותה מידה; סקוואט הגדיל יותר את הארבע ראשי ואת המקרבים.',
    en: 'Hip thrusts and squats grew the glutes alike; squats grew the quads and adductors more.',
    fr: 'Le hip thrust et le squat ont développé les fessiers autant l’un que l’autre ; le squat a davantage développé les quadriceps et les adducteurs.',
  },
} satisfies Record<string, LocalizedText>

// ── Shared pressing pieces
const flatPress = (id: string, src: SourceKey[]) =>
  map(id, 'flat', 'B', [
    r(['PecS'], 3, { ev: 'B', basis: ['emg', 'hd-emg', 'acute-imaging', 'hypertrophy'], src, peak: 'lengthened', note: N.flatPecS }),
    r(['PecC'], 2, { ev: 'B', basis: ['emg', 'hd-emg'], src: ['ridao2020', 'cabral2022'] }),
    r(['PecA'], 2, { ev: 'C', basis: ['emg'], src: ['ridao2020'] }),
    r(['DeltA'], 2, { ev: 'C', basis: ['emg'], src: ['ridao2020'] }),
    r(['TriLat', 'TriMed'], 2, { ev: 'C', basis: ['emg'], src: ['ridao2020'] }),
    c(['TriLong'], 1, { basis: ['length'] }),
    c(['Serr'], 1),
  ])

const inclinePress = (id: string, src: SourceKey[]) =>
  map(id, 'incline-30', 'B', [
    r(['PecC'], 3, {
      ev: 'B', contested: true, basis: ['emg', 'hd-emg', 'acute-imaging', 'hypertrophy'], src, peak: 'lengthened',
      note: N.inclinePecC,
    }),
    r(['PecS'], 2, { ev: 'B', basis: ['emg', 'hd-emg'], src: ['ridao2020', 'cabral2022'] }),
    r(['DeltA'], 2, { ev: 'B', basis: ['emg'], src: ['ridao2020', 'lauver2016'] }),
    r(['TriLat', 'TriMed'], 2, { ev: 'C', basis: ['emg'], src: ['ridao2020'] }),
    c(['PecA'], 1, { src: ['gray1918'] }),
    c(['TriLong'], 1, { basis: ['length'] }),
    c(['Serr'], 1),
  ], { contested: true })

const lateralRaise = (id: string, variant: string, peak: PeakAt) =>
  map(id, variant, 'B', [
    r(['DeltL'], 3, { ev: 'B', basis: ['emg', 'hypertrophy'], src: ['campos2020', 'coratella2020lr', 'larsen2025lr'], peak }),
    c(['TrapU', 'Supra'], 2),
    r(['DeltA'], 1, { ev: 'B', basis: ['emg'], src: ['campos2020', 'coratella2020lr'], note: N.lateralFront }),
    r(['DeltP'], 1, { ev: 'C', basis: ['emg'], src: ['campos2020'] }),
    c(['Serr'], 1),
  ])

// ── The 44 default maps (variant = the clip's set-up)
const BENCH = flatPress('barbell-bench-press', ['ridao2020', 'cabral2022', 'jek2022', 'chaves2020'])
const DB_BENCH = flatPress('dumbbell-bench-press', ['ridao2020', 'cabral2022'])
const INCLINE_BB = inclinePress('incline-barbell-bench-press', ['ridao2020', 'cabral2022', 'jek2022', 'chaves2020', 'lancs2020s'])
const INCLINE_DB = inclinePress('incline-dumbbell-press', ['ridao2020', 'chaves2020', 'lancs2020s'])

const DECLINE = map('decline-barbell-bench-press', 'decline-13', 'C', [
  r(['PecS', 'PecA'], 3, {
    ev: 'C', contested: true, basis: ['emg', 'moment-arm'], src: ['glass1997', 'saeterbakken2017', 'gray1918'],
    peak: 'lengthened', note: N.decline,
  }),
  r(['TriLat', 'TriMed'], 2, { ev: 'C', basis: ['emg'], src: ['saeterbakken2017'] }),
  r(['PecC'], 1, { ev: 'C', contested: true, basis: ['emg', 'moment-arm'], src: ['glass1997', 'saeterbakken2017'] }),
  r(['DeltA'], 1, { ev: 'C', basis: ['emg'], src: ['coratella2020bp'] }),
  c(['TriLong'], 1, { basis: ['length'] }),
], { contested: true, note: N.decline })

const PEC_DECK = map('pec-deck', 'handles-mid-chest', 'B', [
  r(['PecS'], 3, { ev: 'B', basis: ['hypertrophy'], src: ['pecdeck2025'], peak: 'lengthened' }),
  r(['PecC'], 2, { ev: 'C', basis: ['hypertrophy', 'moment-arm'], src: ['pecdeck2025'], note: N.pecDeck }),
  c(['DeltA'], 2),
  c(['PecA'], 1, { src: ['gray1918'] }),
])

const PUSHDOWN = map('rope-triceps-pushdown', 'arms-at-sides', 'B', [
  r(['TriLat', 'TriMed'], 3, { ev: 'B', basis: ['hypertrophy'], src: ['maeo2023', 'stasinaki2018'], peak: 'mid' }),
  r(['TriLong'], 2, { ev: 'C', basis: ['length'], src: ['maeo2023'], note: N.pushdownLong }),
  iso(['Lat', 'DeltP', 'FFlex'], 1),
])

const OVERHEAD_TRI = map('overhead-cable-triceps-extension', 'overhead-cable', 'B', [
  r(['Tri'], 3, {
    ev: 'B', basis: ['hypertrophy', 'length'], src: ['maeo2023', 'stasinaki2018'], peak: 'lengthened', note: N.overheadTri,
  }),
  iso(['Lat', 'Serr'], 1),
])

const CABLE_LATERAL = lateralRaise('cable-lateral-raise-bilateral', 'low-pulleys-crossed', 'lengthened')
const DB_LATERAL = lateralRaise('dumbbell-lateral-raise', 'dumbbell', 'shortened')

const FACE_PULL = map('face-pull', 'eye-level-external-rotation', 'C', [
  r(['DeltP'], 3, { ev: 'C', basis: ['emg', 'moment-arm'], src: ['reinold2004', 'pullapart2022'], peak: 'shortened', note: N.facePull }),
  // align: [reg §5] has the posterior cuff at 2 and the middle trapezius at 3. Both rest on C
  // evidence; the finish in external rotation makes the posterior cuff a prime mover, and this
  // keeps today's lists (upper back primary, traps secondary), as V3-SPEC §8.4 expects.
  r(['PostCuff'], 3, { ev: 'C', basis: ['emg', 'moment-arm'], src: ['reinold2004'] }),
  // D65: the shoulder blades stay forward all set, so the retractors hold the blade (isometric).
  r(['TrapM', 'TrapL'], 2, { ev: 'C', basis: ['emg'], src: ['ekstrom2003'], iso: true }),
  iso(['Rhom'], 2),
  c(['TrapU'], 2),
  iso(['DeltL'], 1),
  c(['LatU', 'Bic', 'Brach', 'BR'], 1),
], { note: N.facePull })

const REVERSE_FLY = map('cable-reverse-fly', 'high-pulleys-crossed', 'C', [
  r(['DeltP'], 3, { ev: 'C', basis: ['emg', 'length'], src: ['franke2015', 'schoenfeld2013rf'], peak: 'lengthened', note: N.rearDelt }),
  // D65: the shoulder blades stay forward all set, so the retractors hold the blade (isometric).
  r(['TrapM'], 2, { ev: 'C', basis: ['emg'], src: ['ekstrom2003'], iso: true }),
  r(['Rhom'], 2, { ev: 'C', basis: ['moment-arm'], iso: true }),
  r(['PostCuff'], 2, { ev: 'C', basis: ['emg'], src: ['schoenfeld2013rf'] }),
  c(['DeltL', 'TrapL', 'TrapU'], 1),
])

const CRUNCH = map('ab-crunch-machine', 'machine', 'C', [
  r(['RAu'], 3, { ev: 'C', contested: true, basis: ['acute-imaging', 'emg'], src: ['gomirato2023', 'lessa2024', 'ra1993'], note: N.abs }),
  r(['RAl'], 2, { ev: 'C', contested: true, basis: ['acute-imaging', 'emg'], src: ['gomirato2023', 'lessa2024', 'ra1993'] }),
  r(['EO'], 2, { ev: 'C', basis: ['emg'], src: ['escamilla2006'] }),
  c(['IO', 'Ilio', 'RF'], 1),
], { contested: true, note: N.abs })

const PULL_UP = map('pull-up', 'overhand-dead-hang', 'B', [
  r(['Lat'], 3, { ev: 'B', basis: ['emg'], src: ['youdas2010', 'doma2013'], peak: 'lengthened', note: N.lats }),
  c(['TMaj'], 3),
  r(['TrapL', 'PostCuff', 'Bic'], 2, { ev: 'C', basis: ['emg'], src: ['youdas2010'] }),
  c(['TrapM', 'Rhom', 'DeltP', 'Brach', 'BR'], 2),
  iso(['FFlex'], 2),
  // align: [reg §5] has the abdominal pectoral part at 2 (one EMG study); 1 keeps chest out of the
  // pull-up's lists, as today.
  r(['PecA'], 1, { ev: 'C', basis: ['emg'], src: ['youdas2010'] }),
  c(['PecS'], 1),
  iso(['ErL', 'EO'], 1),
])

const SEATED_ROW = map('seated-cable-row', 'v-handle-narrow', 'B', [
  r(['LatM', 'LatL'], 3, { ev: 'B', basis: ['hd-emg', 'moment-arm'], src: ['padovan2025'], peak: 'lengthened' }),
  r(['LatU'], 2, { ev: 'C', basis: ['moment-arm'], src: ['latfunct1995', 'gray1918'], note: N.lats }),
  c(['Rhom'], 3),
  // align: [reg §5] has the middle trapezius at 3; the HD-EMG study found MORE trapezius with a wide
  // grip, so 2 with the V-handle keeps today's lists (traps secondary).
  r(['TrapM'], 2, { ev: 'B', basis: ['hd-emg'], src: ['padovan2025'] }),
  c(['TMaj', 'DeltP', 'TrapL', 'Brach', 'BR'], 2),
  // align: biceps 2 (not [reg §5]'s 1), as today: the neutral-grip bias is reasoning only.
  c(['Bic'], 2),
  c(['TrapU'], 1),
  iso(['ErL', 'FFlex'], 1),
])

const INCLINE_CURL = map('seated-dumbbell-curl', 'backrest-65', 'B', [
  r(['BicL'], 3, {
    ev: 'B', basis: ['hypertrophy', 'emg', 'length'], src: ['kassiano2025', 'oliveira2009'], peak: 'mid',
    along: { proximal: 3, distal: 2 }, alongEv: 'B', note: N.inclineCurl,
  }),
  r(['BicS'], 2, {
    ev: 'C', basis: ['length'], src: ['kassiano2025', 'bicepsheads1993'],
    along: { proximal: 2, distal: 1 }, alongEv: 'B', note: N.bicHeads,
  }),
  c(['Brach'], 2),
  // align: brachioradialis 2 (not 1): a substantial elbow flexor in every grip (kleiber2015), as today.
  r(['BR'], 2, { ev: 'C', basis: ['emg'], src: ['kleiber2015'] }),
  iso(['FFlex'], 1),
])

const HAMMER = map('seated-hammer-curl', 'backrest-65-neutral', 'C', [
  r(['Brach'], 3, { ev: 'C', basis: ['moment-arm', 'emg'], src: ['kleiber2015', 'coratella2023bc'] }),
  r(['BR'], 3, { ev: 'C', contested: true, basis: ['emg', 'moment-arm'], src: ['kleiber2015'], note: N.hammer }),
  r(['Bic'], 2, { ev: 'C', basis: ['emg'], src: ['coratella2023bc', 'kleiber2015'] }),
  iso(['FExt', 'FFlex'], 1),
], { contested: true })

const PREACHER = map('preacher-curl-machine', 'machine', 'B', [
  r(['BicS'], 3, {
    ev: 'B', basis: ['hypertrophy', 'length'], src: ['kassiano2025', 'pedrosa2023'], peak: 'lengthened',
    along: { proximal: 2, distal: 3 }, alongEv: 'B', note: N.preacher,
  }),
  c(['Brach'], 3),
  r(['BicL'], 2, {
    ev: 'C', basis: ['length'], src: ['kassiano2025', 'bicepsheads1993'],
    along: { proximal: 1, distal: 2 }, alongEv: 'B', note: N.bicHeads,
  }),
  // align: brachioradialis 2 (not 1), as today.
  r(['BR'], 2, { ev: 'C', basis: ['emg'], src: ['kleiber2015'] }),
])

const BARBELL_CURL = map('barbell-curl', 'standing', 'B', [
  r(['Bic'], 3, { ev: 'B', basis: ['emg', 'hypertrophy'], src: ['oliveira2009'], peak: 'mid' }),
  c(['Brach'], 2),
  // align: brachioradialis 2 (not 1), as today.
  r(['BR'], 2, { ev: 'C', basis: ['emg'], src: ['kleiber2015'] }),
  iso(['FFlex', 'DeltA'], 1),
])

const LEG_PRESS = map('leg-press', 'sled-45-mid-platform', 'B', [
  r(['Vasti'], 3, { ev: 'B', basis: ['hypertrophy'], src: ['maeoKeLp'], peak: 'lengthened' }),
  r(['GMaxL', 'AddMag'], 2, { ev: 'C', basis: ['hypertrophy'], src: ['maeoKeLp', 'kubo2019'], note: N.legPressHip }),
  r(['RF'], 1, { ev: 'B', basis: ['hypertrophy'], src: ['maeoKeLp'], note: N.legPressRF }),
  c(['GMaxU', 'AddL', 'BFlh', 'ST', 'SM'], 1),
  iso(['Sol'], 1),
])

const CALF_RAISE = map('leg-press-calf-raise', 'toes-straight-knees-straight', 'B', [
  r(['Gas'], 3, { ev: 'B', basis: ['hypertrophy', 'length'], src: ['kinoshita2023', 'kassiano2023calf'], peak: 'lengthened', note: N.calf }),
  r(['Sol'], 2, { ev: 'B', basis: ['hypertrophy'], src: ['kinoshita2023'] }),
])

const LEG_EXT = map('leg-extension', 'upright-seat', 'A', [
  r(['RF'], 3, {
    ev: 'A', basis: ['hypertrophy'], src: ['maeoKeLp', 'zabaletaKorta2021', 'ejap2026SquatLe', 'larsen2025Le'],
    peak: 'lengthened', note: N.legExtRF,
  }),
  r(['VL'], 3, { ev: 'B', basis: ['hypertrophy'], src: ['larsen2025Le', 'maeoKeLp'] }),
  c(['VM', 'VI'], 3),
])

const SEATED_LEG_CURL = map('seated-leg-curl', 'seated', 'B', [
  r(['ST'], 3, {
    ev: 'B', basis: ['hypertrophy', 'hd-emg'], src: ['maeo2021', 'hegyi2019'], peak: 'lengthened',
    along: { proximal: 3, distal: 2 }, alongEv: 'C', note: N.seatedCurl,
  }),
  r(['SM'], 3, { ev: 'B', basis: ['hypertrophy', 'length'], src: ['maeo2021'], note: N.seatedCurl }),
  r(['BFsh'], 3, { ev: 'C', basis: ['moment-arm'], src: ['maeo2021'] }),
  r(['BFlh'], 2, { ev: 'C', basis: ['hypertrophy', 'length'], src: ['maeo2021'] }),
  c(['Gas'], 1),
])

const LYING_LEG_CURL = map('lying-leg-curl', 'prone', 'B', [
  r(['ST'], 3, {
    ev: 'B', basis: ['hypertrophy', 'hd-emg'], src: ['maeo2021', 'hegyi2019'], peak: 'mid',
    along: { proximal: 3, distal: 2 }, alongEv: 'C', note: N.stAlong,
  }),
  r(['BFsh'], 3, { ev: 'C', basis: ['moment-arm'], src: ['maeo2021'] }),
  r(['SM', 'BFlh'], 2, { ev: 'B', basis: ['hypertrophy', 'length'], src: ['maeo2021'], note: N.lyingCurl }),
  c(['Gas'], 1),
])

const ABDUCTION = map('hip-abduction-machine', 'seated-upright', 'B', [
  r(['GMed'], 3, { ev: 'B', basis: ['hypertrophy', 'moment-arm'], src: ['attarieh2026'], peak: 'shortened' }),
  r(['GMaxU'], 3, { ev: 'B', basis: ['hypertrophy', 'emg'], src: ['attarieh2026', 'selkowitz2016'], peak: 'shortened', note: N.abduction }),
  r(['GMin'], 2, { ev: 'C', basis: ['moment-arm'], src: ['attarieh2026'] }),
  r(['GMaxL'], 1, { ev: 'B', basis: ['hypertrophy'], src: ['attarieh2026'] }),
  r(['TFL'], 1, { ev: 'C', basis: ['emg'], src: ['hipflexabd2025'] }),
], { note: N.abduction })

const ADDUCTION = map('hip-adduction-machine', 'seated', 'C', [
  c(['AddL'], 3, { src: ['gray1918'], peak: 'lengthened' }),
  c(['AddMag', 'Grac'], 2),
  c(['GMaxL'], 1),
])

const BACK_EXT = map('back-extension-45', 'hip-hinge', 'B', [
  r(['BFlh'], 3, { ev: 'B', basis: ['hypertrophy', 'hd-emg'], src: ['bourne2017', 'hegyi2019'], peak: 'mid', note: N.backExtBF }),
  r(['SM'], 3, { ev: 'C', basis: ['hypertrophy'], src: ['bourne2017'] }),
  // Hip extension grew the lower gluteus maximus more than the upper (attarieh2026, a standing cable
  // hip extension; extrapolated here).
  r(['GMaxL'], 3, { ev: 'C', basis: ['hypertrophy', 'moment-arm'], src: ['attarieh2026'] }),
  r(['ST'], 2, { ev: 'B', basis: ['hypertrophy'], src: ['bourne2017'] }),
  c(['GMaxU'], 2),
  r(['ErL', 'ErT'], 2, { ev: 'C', basis: ['emg'], src: ['jssm2021'], iso: true }),
  // align: adductor magnus 1 (not [reg §5]'s 2, mechanics only), so the back extension does not
  // start counting adductors.
  c(['AddMag'], 1),
  iso(['QL'], 1),
])

// The clip lies on its right hip, so the LEFT side is on top: its lateral flexors lift the trunk (and
// lower it under control) while the bottom side's are only stretched. The set is repeated on the
// other side.
const SIDE_BACK_EXT = map('side-back-extension', 'bench-45-side', 'C', [
  r(['EO', 'IO'], 3, { ev: 'C', basis: ['moment-arm', 'emg'], src: ['kavcic2004'], peak: 'mid', side: 'l' }),
  // align: quadratus lumborum 2 (not [reg §5]'s 3, reasoning only): lower back stays secondary.
  r(['QL'], 2, { ev: 'C', basis: ['moment-arm', 'emg'], src: ['kavcic2004'], side: 'l' }),
  c(['ErL'], 2, { side: 'l' }),
  c(['RA'], 1, { side: 'l' }),
])

const SQUAT = map('barbell-back-squat', 'parallel', 'A', [
  r(['VL'], 3, {
    ev: 'A', basis: ['hypertrophy'], src: ['kubo2019', 'ejap2026SquatLe', 'zabaletaKorta2021', 'kojic2022'],
    peak: 'lengthened', along: { proximal: 2, middle: 3, distal: 3 }, alongEv: 'C',
  }),
  r(['VM', 'VI'], 3, { ev: 'A', basis: ['hypertrophy'], src: ['kubo2019', 'kojic2022'] }),
  r(['GMaxL'], 3, { ev: 'A', basis: ['hypertrophy'], src: ['kubo2019', 'plotkin2023'], peak: 'lengthened' }),
  c(['GMaxU'], 2),
  r(['AddMag'], 2, { ev: 'A', basis: ['hypertrophy'], src: ['kubo2019', 'plotkin2023'] }),
  iso(['ErL', 'ErT'], 2),
  r(['RF'], 1, {
    ev: 'A', contested: true, basis: ['hypertrophy'], src: ['kubo2019', 'ejap2026SquatLe', 'zabaletaKorta2021', 'kojic2022'],
    note: N.squatRF,
  }),
  r(['BFlh', 'ST', 'SM'], 1, { ev: 'B', basis: ['hypertrophy'], src: ['kubo2019'] }),
  c(['AddL', 'Sol'], 1),
  iso(['RA', 'EO', 'IO'], 1),
], { note: N.squatRF })

const DEADLIFT = map('conventional-deadlift', 'conventional', 'C', [
  r(['GMaxL'], 3, { ev: 'C', contested: true, basis: ['emg', 'moment-arm'], src: ['deadliftreview2020', 'lee2018'], peak: 'lengthened' }),
  r(['ErL', 'ErT'], 3, { ev: 'C', contested: true, basis: ['emg'], src: ['deadliftreview2020'], note: N.deadlift }),
  // align: adductor magnus 2 (not [reg §5]'s 3, mechanics only), as today.
  c(['AddMag'], 2),
  r(['Vasti'], 2, { ev: 'C', basis: ['emg'], src: ['lee2018'] }),
  r(['BFlh', 'ST', 'SM'], 2, { ev: 'C', contested: true, basis: ['emg', 'length'], src: ['deadliftreview2020', 'lee2018'] }),
  c(['GMaxU'], 2),
  // align: rhomboids 2 (isometric), like the middle trapezius; [reg §5] has 1. Today counts upper back.
  iso(['TrapU', 'TrapM', 'Rhom', 'Lat', 'FFlex'], 2),
  c(['RF'], 1),
  iso(['RA', 'EO', 'IO'], 1),
], { contested: true, note: N.deadlift })

const RDL = map('romanian-deadlift', 'barbell', 'B', [
  r(['SM'], 3, { ev: 'B', basis: ['hypertrophy'], src: ['morin2025'], peak: 'lengthened', note: N.rdlSM }),
  r(['BFlh'], 3, { ev: 'B', basis: ['hypertrophy'], src: ['bourne2017', 'morin2025'], peak: 'lengthened' }),
  r(['GMaxL'], 3, { ev: 'C', basis: ['emg', 'moment-arm'], src: ['coratella2022rdl'] }),
  r(['ST'], 2, { ev: 'B', basis: ['hypertrophy', 'emg'], src: ['morin2025', 'deadliftreview2020'] }),
  c(['AddMag', 'GMaxU'], 2),
  r(['ErL', 'ErT'], 2, { ev: 'C', basis: ['emg'], src: ['coratella2022rdl'], iso: true }),
  iso(['FFlex'], 2),
  iso(['TrapU', 'Lat'], 1),
])

const OHP = map('standing-overhead-press', 'standing-barbell', 'B', [
  r(['DeltA'], 3, { ev: 'B', basis: ['emg'], src: ['campos2020', 'saeterbakkenFimland2013'], peak: 'lengthened' }),
  r(['DeltL'], 2, { ev: 'B', basis: ['emg'], src: ['campos2020'] }),
  r(['Tri'], 2, { ev: 'C', basis: ['emg'], src: ['saeterbakkenFimland2013'] }),
  r(['TrapU'], 2, { ev: 'C', basis: ['emg', 'moment-arm'], src: ['ekstrom2003'] }),
  c(['Serr'], 2),
  // align: clavicular pectoral part 2 (not 1): a shoulder flexor early in the press; keeps today's
  // upper-chest secondary.
  c(['PecC'], 2, { src: ['gray1918'] }),
  r(['DeltP'], 1, { ev: 'B', basis: ['emg'], src: ['campos2020'] }),
  c(['TrapL'], 1),
  iso(['RA', 'EO', 'ErL'], 1),
])

const SEATED_DB_PRESS = map('seated-dumbbell-shoulder-press', 'seated-backrest', 'B', [
  r(['DeltA'], 3, { ev: 'B', basis: ['emg'], src: ['saeterbakkenFimland2013', 'campos2020'], peak: 'lengthened' }),
  r(['DeltL'], 2, { ev: 'B', basis: ['emg'], src: ['saeterbakkenFimland2013'] }),
  r(['TriLat', 'TriMed'], 2, { ev: 'C', basis: ['emg'], src: ['saeterbakkenFimland2013'] }),
  r(['TrapU'], 2, { ev: 'C', basis: ['emg', 'moment-arm'], src: ['ekstrom2003'] }),
  c(['Serr'], 2),
  // align: clavicular pectoral part 2 (not 1), as in the standing press; keeps upper-chest secondary.
  c(['PecC'], 2, { src: ['gray1918'] }),
  c(['TriLong'], 1, { basis: ['length'] }),
  r(['DeltP'], 1, { ev: 'B', basis: ['emg'], src: ['campos2020'] }),
  c(['TrapL'], 1),
])

const PULLDOWN = map('lat-pulldown', 'overhand-wide', 'B', [
  r(['Lat'], 3, { ev: 'B', basis: ['emg'], src: ['doma2013', 'buonsenso2025'], peak: 'lengthened', note: N.lats }),
  c(['TMaj'], 3),
  r(['TrapL', 'TrapM'], 2, { ev: 'C', basis: ['emg'], src: ['doma2013', 'youdas2010'] }),
  c(['Rhom', 'PostCuff', 'DeltP', 'Bic', 'Brach', 'BR'], 2),
  c(['PecA'], 1),
  iso(['FFlex'], 1),
])

const BB_ROW = map('barbell-bent-over-row', 'torso-30-45-elbows-45', 'C', [
  r(['LatU', 'LatM'], 3, { ev: 'C', basis: ['hd-emg', 'moment-arm'], src: ['padovan2025', 'latfunct1995'], peak: 'shortened', note: N.lats }),
  c(['Rhom'], 3),
  r(['LatL'], 2, { ev: 'C', basis: ['moment-arm'], src: ['latfunct1995', 'gray1918'] }),
  // align: middle trapezius 2 and biceps 2 (not 3 and 1): reasoning only; keeps today's lists.
  r(['TrapM'], 2, { ev: 'C', basis: ['hd-emg'], src: ['padovan2025'] }),
  c(['TMaj', 'DeltP', 'TrapL', 'TrapU', 'Brach', 'BR', 'Bic'], 2),
  iso(['ErL', 'ErT'], 2),
  iso(['GMaxL', 'BFlh', 'SM', 'FFlex'], 1),
])

const ONE_ARM_ROW = map('one-arm-dumbbell-row', 'neutral-elbow-to-hip', 'C', [
  r(['LatM', 'LatL'], 3, { ev: 'C', basis: ['moment-arm'], src: ['latfunct1995', 'gray1918'], peak: 'shortened', side: 'r', note: N.lats }),
  // align: rhomboids 3 and biceps 2 (not 2 and 1): reasoning only; keeps today's lists.
  c(['Rhom'], 3, { side: 'r' }),
  c(['LatU', 'TMaj', 'DeltP', 'Brach', 'BR', 'Bic'], 2, { side: 'r' }),
  r(['TrapM'], 2, { ev: 'C', basis: ['emg', 'moment-arm'], src: ['ekstrom2003'], side: 'r' }),
  c(['TrapL'], 1, { side: 'r' }),
  iso(['FFlex'], 1, { side: 'r' }),
  iso(['EO', 'IO'], 1),
])

const DIP = map('parallel-bar-dip', 'torso-forward', 'C', [
  r(['PecS', 'PecA'], 3, { ev: 'C', basis: ['moment-arm', 'emg'], src: ['mckenzie2022', 'gray1918'], peak: 'lengthened', note: N.fibreOnly }),
  r(['TriLat', 'TriMed'], 3, { ev: 'C', basis: ['emg'], src: ['mckenzie2022'] }),
  c(['TriLong'], 2, { basis: ['length'] }),
  r(['DeltA'], 2, { ev: 'C', basis: ['emg'], src: ['mckenzie2022'] }),
  c(['PecC'], 1, { src: ['gray1918'] }),
  iso(['TrapL', 'LatL'], 1),
])

const PUSH_UP = map('push-up', 'standard', 'B', [
  r(['PecS'], 3, { ev: 'B', basis: ['emg', 'hypertrophy'], src: ['calatayud2015', 'kikuchi2017'], peak: 'lengthened' }),
  r(['PecC'], 2, { ev: 'C', basis: ['emg'], src: ['ridao2020'] }),
  r(['DeltA', 'TriLat', 'TriMed'], 2, { ev: 'C', basis: ['emg'], src: ['calatayud2015'] }),
  c(['Serr'], 2),
  c(['PecA'], 1),
  c(['TriLong'], 1, { basis: ['length'] }),
  iso(['RA', 'EO'], 1),
])

const BSS = map('bulgarian-split-squat', 'rear-foot-elevated', 'C', [
  r(['Vasti', 'GMaxL'], 3, { ev: 'C', basis: ['emg', 'hypertrophy'], src: ['rfess2019', 'kubo2019'], peak: 'lengthened', side: 'l' }),
  r(['GMed'], 2, { ev: 'C', basis: ['emg'], src: ['rfess2019'], side: 'l' }),
  c(['GMaxU', 'AddMag'], 2, { side: 'l' }),
  c(['RF'], 1, { side: 'l', note: N.bssRF }),
  c(['BFlh', 'ST', 'SM', 'GMin', 'AddL', 'Sol'], 1, { side: 'l' }),
  iso(['EO', 'IO'], 1),
], { contested: true })

const HIP_THRUST = map('barbell-hip-thrust', 'barbell-bench', 'B', [
  r(['GMaxL', 'GMaxU'], 3, { ev: 'B', basis: ['emg', 'hypertrophy'], src: ['contreras2015', 'plotkin2023'], peak: 'shortened', note: N.hipThrust }),
  r(['BFlh'], 2, { ev: 'C', basis: ['emg'], src: ['contreras2015'] }),
  c(['ST', 'SM', 'GMed'], 1),
  r(['Vasti', 'AddMag'], 1, { ev: 'B', basis: ['hypertrophy'], src: ['plotkin2023'] }),
  iso(['ErL'], 1),
])

const PLANK = map('plank', 'forearm', 'C', [
  iso(['RA'], 3, { basis: ['emg'], src: ['plank2017'] }),
  iso(['EO'], 2, { basis: ['emg'], src: ['plank2017'] }),
  iso(['IO', 'DeltA', 'Serr', 'RF', 'GMaxL'], 1),
])

const CROSSOVER = map('cable-crossover', 'high-to-low', 'C', [
  c(['PecS', 'PecA'], 3, { src: ['gray1918'], peak: 'lengthened', note: N.fibreOnly }),
  // align: anterior deltoid 2 (not 1), like the pec deck: reasoning only; keeps today's lists.
  c(['DeltA'], 2),
  c(['PecC'], 1, { src: ['gray1918'] }),
  c(['LatL'], 1),
])

const LEG_RAISE = map('hanging-leg-raise', 'straight-legs', 'C', [
  r(['Ilio'], 3, { ev: 'C', basis: ['emg', 'moment-arm'], src: ['escamilla2006'] }),
  r(['RAl'], 3, { ev: 'C', contested: true, basis: ['emg'], src: ['escamilla2006', 'gomirato2023'], note: N.abs }),
  r(['RAu'], 2, { ev: 'C', contested: true, basis: ['emg'], src: ['escamilla2006'] }),
  r(['EO', 'IO'], 2, { ev: 'C', basis: ['emg'], src: ['escamilla2006'] }),
  iso(['FFlex'], 2),
  // align: rectus femoris 1 (not [reg §5]'s 2): it works as a hip flexor here, and as a quadriceps
  // region it would otherwise start counting quads.
  c(['RF'], 1, { note: N.hlrRF }),
  c(['TFL'], 1),
  iso(['Lat'], 1),
], { contested: true })

const SKULL = map('lying-ez-bar-skull-crusher', 'arms-tilted-back', 'C', [
  r(['Tri'], 3, { ev: 'C', basis: ['length'], src: ['maeo2023'], peak: 'lengthened', note: N.skull }),
  iso(['Lat', 'FFlex'], 1),
])

export const DEFAULT_WORK_MAPS: readonly RegionalWorkMap[] = [
  BENCH, DECLINE, INCLINE_BB, PEC_DECK, PUSHDOWN, OVERHEAD_TRI, CABLE_LATERAL, FACE_PULL, REVERSE_FLY, CRUNCH,
  PULL_UP, SEATED_ROW, INCLINE_CURL, HAMMER, PREACHER, LEG_PRESS, CALF_RAISE, LEG_EXT, SEATED_LEG_CURL,
  LYING_LEG_CURL, ABDUCTION, ADDUCTION, BACK_EXT, SIDE_BACK_EXT, SQUAT, DEADLIFT, RDL, OHP, SEATED_DB_PRESS,
  INCLINE_DB, DB_BENCH, PULLDOWN, BB_ROW, ONE_ARM_ROW, DIP, PUSH_UP, BSS, HIP_THRUST, PLANK, CROSSOVER,
  DB_LATERAL, BARBELL_CURL, LEG_RAISE, SKULL,
]

// ── Technique variants ([reg §6]); each is a separate entry keyed by `variant`. The clips show the
// default set-ups, so the 3D viewer draws these only if a clip with that set-up exists (§8.2 rule 3).
export const VARIANT_WORK_MAPS: readonly RegionalWorkMap[] = [
  variantOf(LEG_EXT, 'reclined-seat', 'B', {
    set: [r(['RF'], 3, {
      ev: 'B', basis: ['hypertrophy', 'length'], src: ['larsen2025Le', 'maeoKeLp', 'zabaletaKorta2021', 'ejap2026SquatLe'],
      peak: 'lengthened', note: N.legExtRF,
    })],
  }),
  variantOf(SQUAT, 'below-parallel', 'B', {
    set: [r(['AddMag'], 3, { ev: 'B', basis: ['hypertrophy'], src: ['kubo2019'] })],
  }),
  variantOf(SQUAT, 'half', 'B', {
    set: [
      r(['GMaxL'], 2, { ev: 'B', basis: ['hypertrophy'], src: ['kubo2019'] }),
      r(['AddMag'], 1, { ev: 'B', basis: ['hypertrophy'], src: ['kubo2019'] }),
    ],
  }),
  variantOf(CALF_RAISE, 'toes-out', 'C', {
    contested: true,
    set: [
      r(['GasM'], 3, { ev: 'B', basis: ['hypertrophy'], src: ['kinoshita2023', 'nunes2020'], peak: 'lengthened' }),
      r(['GasL'], 2, { ev: 'C', contested: true, basis: ['hypertrophy'], src: ['nunes2020'] }),
    ],
  }),
  variantOf(CALF_RAISE, 'toes-in', 'C', {
    contested: true,
    set: [
      r(['GasL'], 3, { ev: 'B', basis: ['hypertrophy'], src: ['kinoshita2023', 'nunes2020'], peak: 'lengthened' }),
      r(['GasM'], 2, { ev: 'C', contested: true, basis: ['hypertrophy'], src: ['nunes2020'] }),
    ],
  }),
  variantOf(BACK_EXT, 'spine-dominant', 'C', {
    set: [r(['ErL', 'ErT'], 3, { ev: 'C', basis: ['moment-arm'], src: ['jssm2021'] }), c(['GMaxL', 'GMaxU', 'BFlh', 'SM'], 1)],
  }),
  variantOf(SEATED_ROW, 'wide-grip-flared', 'B', {
    set: [
      r(['TrapM'], 3, { ev: 'B', basis: ['hd-emg'], src: ['padovan2025'] }),
      r(['TrapU'], 2, { ev: 'B', basis: ['hd-emg'], src: ['padovan2025'] }),
      r(['DeltL'], 1, { ev: 'B', basis: ['hd-emg'], src: ['padovan2025'] }),
      c(['LatL'], 2, { src: ['latfunct1995'] }),
    ],
  }),
  variantOf(PULL_UP, 'chin-up', 'B', {
    set: [
      r(['Bic'], 3, { ev: 'B', basis: ['emg'], src: ['youdas2010'] }),
      r(['PecS'], 2, { ev: 'C', basis: ['emg'], src: ['youdas2010'] }),
      r(['TrapL'], 1, { ev: 'C', basis: ['emg'], src: ['youdas2010'] }),
    ],
  }),
  variantOf(INCLINE_BB, 'incline-45', 'C', {
    contested: true,
    set: [r(['DeltA'], 3, { ev: 'C', contested: true, basis: ['emg'], src: ['ridao2020', 'lancs2020s', 'lauver2016'] })],
  }),
  variantOf(INCLINE_DB, 'incline-45', 'C', {
    contested: true,
    set: [r(['DeltA'], 3, { ev: 'C', contested: true, basis: ['emg'], src: ['ridao2020', 'lancs2020s', 'lauver2016'] })],
  }),
  variantOf(DIP, 'upright-torso', 'C', {
    set: [c(['PecS', 'PecA'], 2, { src: ['gray1918'] })],
  }),
  // The tensor fasciae latae drops out with the torso hinged forward (preprint); the rest is unchanged.
  variantOf(ABDUCTION, 'torso-forward', 'C', { remove: ['TFL'] }),
  variantOf(INCLINE_CURL, 'backrest-45', 'C', {
    set: [r(['BicL'], 3, {
      ev: 'B', basis: ['hypertrophy', 'length'], src: ['kassiano2025'], along: { proximal: 3, distal: 1 }, alongEv: 'C',
    })],
  }),
]

export const WORK_MAPS: readonly RegionalWorkMap[] = [...DEFAULT_WORK_MAPS, ...VARIANT_WORK_MAPS]

/** The map for an exercise and set-up, or null. */
export function workMapFor(exerciseId: string, variant: string): RegionalWorkMap | null {
  return WORK_MAPS.find((m) => m.exerciseId === exerciseId && m.variant === variant) ?? null
}

/**
 * The map that matches the exercise's clip (§8.2 rule 3), or null: a custom exercise, or a library
 * exercise whose clip set-up has no map, falls back to the v2 highlight.
 */
export function clipWorkMap(exerciseId: string): RegionalWorkMap | null {
  const v = clipVariantOf(exerciseId)
  return v == null ? null : workMapFor(exerciseId, v)
}

/** All maps (default and variants) for one exercise. */
export const workMapsOf = (exerciseId: string): RegionalWorkMap[] => WORK_MAPS.filter((m) => m.exerciseId === exerciseId)
