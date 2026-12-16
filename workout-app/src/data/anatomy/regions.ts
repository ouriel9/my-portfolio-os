/**
 * The region atlas: the single source of region ids for the anatomy layer and the regional work
 * map (V3-SPEC §8, X8). It is [ana §5.1] plus the four X8 additions (supraspinatus, quadratus
 * lumborum, gluteus minimus, tibialis anterior); adductor brevis and pectineus fold into
 * `adductor-longus`. A contract test rejects any id that is not in this list.
 *
 * Each region rolls up to one of the 22 v2 `MuscleId`s (or `null` for muscles v2 never counted),
 * so history, weekly volume and the v2 highlight keep working without a migration.
 *
 * `muscle` groups the regions of one anatomical muscle (the three parts of the pectoralis major,
 * the heads of the triceps). The work map's "uniform unless sourced" rule (V3-SPEC §8.2 rule 1)
 * works per anatomical muscle, not per v2 `MuscleId`: the three deltoid parts are one muscle with
 * three roll-ups.
 *
 * `depth: 'deep'` follows V3-SPEC §8.1: drawn as a dashed outline with a faint fill under a
 * "deep" label (brachialis, vastus intermedius, biceps femoris short head, soleus, rhomboids,
 * iliopsoas, internal oblique, the rotator cuff), plus the deep X8 additions (quadratus lumborum,
 * gluteus minimus).
 *
 * Names are anatomical Hebrew and English. No rendering here.
 */
import type { LocalizedText, MuscleId } from '@/core/types'

export type RegionDepth = 'surface' | 'deep'

export interface RegionDef {
  /** Atlas id, e.g. 'pec-major.clavicular'. Never renamed once shipped. */
  id: string
  /** Short code ('PecC'), for the data tables, docs and the dev overlay only. */
  code: string
  /** The anatomical muscle this region belongs to (several regions can share one). */
  muscle: string
  /** Roll-up for weekly volume and the v2 highlight; `null` = drawn in 3D only, never counted. */
  rollUp: MuscleId | null
  depth: RegionDepth
  name: LocalizedText
}

export const REGIONS = [
  // ── Chest
  { id: 'pec-major.clavicular', code: 'PecC', muscle: 'pectoralis-major', rollUp: 'upper-chest', depth: 'surface',
    name: { he: 'החזה הגדול, החלק הבריחי', en: 'Pectoralis major, clavicular part', fr: 'Grand pectoral, faisceau claviculaire' } },
  { id: 'pec-major.sternocostal', code: 'PecS', muscle: 'pectoralis-major', rollUp: 'chest', depth: 'surface',
    name: { he: 'החזה הגדול, חלק עצם החזה והצלעות', en: 'Pectoralis major, sternocostal part', fr: 'Grand pectoral, faisceau sterno-costal' } },
  { id: 'pec-major.abdominal', code: 'PecA', muscle: 'pectoralis-major', rollUp: 'chest', depth: 'surface',
    name: { he: 'החזה הגדול, החלק הבטני', en: 'Pectoralis major, abdominal part', fr: 'Grand pectoral, faisceau abdominal' } },
  { id: 'serratus-anterior', code: 'Serr', muscle: 'serratus-anterior', rollUp: null, depth: 'surface',
    name: { he: 'המשורי הקדמי', en: 'Serratus anterior', fr: 'Dentelé antérieur' } },

  // ── Shoulder
  { id: 'deltoid.anterior', code: 'DeltA', muscle: 'deltoid', rollUp: 'front-delts', depth: 'surface',
    name: { he: 'הדלתואיד, החלק הקדמי', en: 'Deltoid, anterior part', fr: 'Deltoïde, faisceau antérieur' } },
  { id: 'deltoid.lateral', code: 'DeltL', muscle: 'deltoid', rollUp: 'side-delts', depth: 'surface',
    name: { he: 'הדלתואיד, החלק האמצעי', en: 'Deltoid, middle part', fr: 'Deltoïde, faisceau moyen' } },
  { id: 'deltoid.posterior', code: 'DeltP', muscle: 'deltoid', rollUp: 'rear-delts', depth: 'surface',
    name: { he: 'הדלתואיד, החלק האחורי', en: 'Deltoid, posterior part', fr: 'Deltoïde, faisceau postérieur' } },
  { id: 'supraspinatus', code: 'Supra', muscle: 'supraspinatus', rollUp: null, depth: 'deep',
    name: { he: 'העל-שוכתי', en: 'Supraspinatus', fr: 'Supra-épineux' } },
  { id: 'infraspinatus', code: 'Infra', muscle: 'infraspinatus', rollUp: 'upper-back', depth: 'deep',
    name: { he: 'התת-שוכתי', en: 'Infraspinatus', fr: 'Infra-épineux' } },
  { id: 'teres-minor', code: 'TMin', muscle: 'teres-minor', rollUp: 'upper-back', depth: 'deep',
    name: { he: 'העגול הקטן', en: 'Teres minor', fr: 'Petit rond' } },
  { id: 'teres-major', code: 'TMaj', muscle: 'teres-major', rollUp: 'lats', depth: 'surface',
    name: { he: 'העגול הגדול', en: 'Teres major', fr: 'Grand rond' } },

  // ── Back
  { id: 'lats.upper', code: 'LatU', muscle: 'latissimus-dorsi', rollUp: 'lats', depth: 'surface',
    name: { he: 'הרחב הגבי, החלק העליון', en: 'Latissimus dorsi, upper part', fr: 'Grand dorsal, partie supérieure' } },
  { id: 'lats.middle', code: 'LatM', muscle: 'latissimus-dorsi', rollUp: 'lats', depth: 'surface',
    name: { he: 'הרחב הגבי, החלק האמצעי', en: 'Latissimus dorsi, middle part', fr: 'Grand dorsal, partie moyenne' } },
  { id: 'lats.lower', code: 'LatL', muscle: 'latissimus-dorsi', rollUp: 'lats', depth: 'surface',
    name: { he: 'הרחב הגבי, החלק התחתון', en: 'Latissimus dorsi, lower part', fr: 'Grand dorsal, partie inférieure' } },
  { id: 'trapezius.upper', code: 'TrapU', muscle: 'trapezius', rollUp: 'traps', depth: 'surface',
    name: { he: 'הטרפז, החלק העליון', en: 'Trapezius, upper part', fr: 'Trapèze, faisceau supérieur' } },
  { id: 'trapezius.middle', code: 'TrapM', muscle: 'trapezius', rollUp: 'traps', depth: 'surface',
    name: { he: 'הטרפז, החלק האמצעי', en: 'Trapezius, middle part', fr: 'Trapèze, faisceau moyen' } },
  { id: 'trapezius.lower', code: 'TrapL', muscle: 'trapezius', rollUp: 'traps', depth: 'surface',
    name: { he: 'הטרפז, החלק התחתון', en: 'Trapezius, lower part', fr: 'Trapèze, faisceau inférieur' } },
  { id: 'rhomboids', code: 'Rhom', muscle: 'rhomboids', rollUp: 'upper-back', depth: 'deep',
    name: { he: 'המעוינים', en: 'Rhomboids', fr: 'Rhomboïdes' } },
  { id: 'erector-spinae.thoracic', code: 'ErT', muscle: 'erector-spinae', rollUp: 'lower-back', depth: 'surface',
    name: { he: 'זוקף הגו, החלק החזי', en: 'Erector spinae, thoracic part', fr: 'Érecteurs du rachis, partie thoracique' } },
  { id: 'erector-spinae.lumbar', code: 'ErL', muscle: 'erector-spinae', rollUp: 'lower-back', depth: 'surface',
    name: { he: 'זוקף הגו, החלק המותני', en: 'Erector spinae, lumbar part', fr: 'Érecteurs du rachis, partie lombaire' } },
  { id: 'quadratus-lumborum', code: 'QL', muscle: 'quadratus-lumborum', rollUp: 'lower-back', depth: 'deep',
    name: { he: 'המרובע המותני', en: 'Quadratus lumborum', fr: 'Carré des lombes' } },

  // ── Arm
  { id: 'biceps.long', code: 'BicL', muscle: 'biceps-brachii', rollUp: 'biceps', depth: 'surface',
    name: { he: 'הדו-ראשי של הזרוע, הראש הארוך', en: 'Biceps brachii, long head', fr: 'Biceps brachial, chef long' } },
  { id: 'biceps.short', code: 'BicS', muscle: 'biceps-brachii', rollUp: 'biceps', depth: 'surface',
    name: { he: 'הדו-ראשי של הזרוע, הראש הקצר', en: 'Biceps brachii, short head', fr: 'Biceps brachial, chef court' } },
  { id: 'brachialis', code: 'Brach', muscle: 'brachialis', rollUp: 'brachialis', depth: 'deep',
    name: { he: 'הזרועי (ברכיאליס)', en: 'Brachialis', fr: 'Brachial' } },
  { id: 'brachioradialis', code: 'BR', muscle: 'brachioradialis', rollUp: 'forearms', depth: 'surface',
    name: { he: 'הזרועי-חישורי', en: 'Brachioradialis', fr: 'Brachio-radial' } },
  { id: 'forearm.flexors', code: 'FFlex', muscle: 'forearm-flexors', rollUp: 'forearms', depth: 'surface',
    name: { he: 'כופפי האמה', en: 'Forearm flexors', fr: 'Fléchisseurs de l’avant-bras' } },
  { id: 'forearm.extensors', code: 'FExt', muscle: 'forearm-extensors', rollUp: 'forearms', depth: 'surface',
    name: { he: 'פושטי האמה', en: 'Forearm extensors', fr: 'Extenseurs de l’avant-bras' } },
  { id: 'triceps.long', code: 'TriLong', muscle: 'triceps-brachii', rollUp: 'triceps', depth: 'surface',
    name: { he: 'התלת-ראשי, הראש הארוך', en: 'Triceps, long head', fr: 'Triceps, chef long' } },
  { id: 'triceps.lateral', code: 'TriLat', muscle: 'triceps-brachii', rollUp: 'triceps', depth: 'surface',
    name: { he: 'התלת-ראשי, הראש הצידי', en: 'Triceps, lateral head', fr: 'Triceps, chef latéral' } },
  { id: 'triceps.medial', code: 'TriMed', muscle: 'triceps-brachii', rollUp: 'triceps', depth: 'surface',
    name: { he: 'התלת-ראשי, הראש הפנימי', en: 'Triceps, medial head', fr: 'Triceps, chef médial' } },

  // ── Trunk
  { id: 'rectus-abdominis.upper', code: 'RAu', muscle: 'rectus-abdominis', rollUp: 'abs', depth: 'surface',
    name: { he: 'הבטן הישר, החלק העליון', en: 'Rectus abdominis, upper part', fr: 'Droit de l’abdomen, partie supérieure' } },
  { id: 'rectus-abdominis.lower', code: 'RAl', muscle: 'rectus-abdominis', rollUp: 'abs', depth: 'surface',
    name: { he: 'הבטן הישר, החלק התחתון', en: 'Rectus abdominis, lower part', fr: 'Droit de l’abdomen, partie inférieure' } },
  { id: 'external-oblique', code: 'EO', muscle: 'external-oblique', rollUp: 'obliques', depth: 'surface',
    name: { he: 'האלכסוני החיצוני', en: 'External oblique', fr: 'Oblique externe' } },
  { id: 'internal-oblique', code: 'IO', muscle: 'internal-oblique', rollUp: 'obliques', depth: 'deep',
    name: { he: 'האלכסוני הפנימי', en: 'Internal oblique', fr: 'Oblique interne' } },

  // ── Hip
  { id: 'iliopsoas', code: 'Ilio', muscle: 'iliopsoas', rollUp: 'hip-flexors', depth: 'deep',
    name: { he: 'הכסלי-מותני', en: 'Iliopsoas', fr: 'Psoas-iliaque' } },
  { id: 'sartorius', code: 'Sart', muscle: 'sartorius', rollUp: 'hip-flexors', depth: 'surface',
    name: { he: 'החייט', en: 'Sartorius', fr: 'Sartorius' } },
  { id: 'tensor-fasciae-latae', code: 'TFL', muscle: 'tensor-fasciae-latae', rollUp: 'abductors', depth: 'surface',
    name: { he: 'מותח החיתולית הרחבה', en: 'Tensor fasciae latae', fr: 'Tenseur du fascia lata' } },
  { id: 'gluteus-medius', code: 'GMed', muscle: 'gluteus-medius', rollUp: 'abductors', depth: 'surface',
    name: { he: 'העכוז האמצעי', en: 'Gluteus medius', fr: 'Moyen fessier' } },
  { id: 'gluteus-minimus', code: 'GMin', muscle: 'gluteus-minimus', rollUp: 'abductors', depth: 'deep',
    name: { he: 'העכוז הקטן', en: 'Gluteus minimus', fr: 'Petit fessier' } },
  { id: 'gluteus-maximus.upper', code: 'GMaxU', muscle: 'gluteus-maximus', rollUp: 'glutes', depth: 'surface',
    name: { he: 'העכוז הגדול, החלק העליון', en: 'Gluteus maximus, upper part', fr: 'Grand fessier, partie supérieure' } },
  { id: 'gluteus-maximus.lower', code: 'GMaxL', muscle: 'gluteus-maximus', rollUp: 'glutes', depth: 'surface',
    name: { he: 'העכוז הגדול, החלק התחתון', en: 'Gluteus maximus, lower part', fr: 'Grand fessier, partie inférieure' } },
  { id: 'adductor-magnus', code: 'AddMag', muscle: 'adductor-magnus', rollUp: 'adductors', depth: 'surface',
    name: { he: 'המקרב הגדול', en: 'Adductor magnus', fr: 'Grand adducteur' } },
  // Adductor brevis and pectineus are folded in here (X8).
  { id: 'adductor-longus', code: 'AddL', muscle: 'adductor-longus', rollUp: 'adductors', depth: 'surface',
    name: { he: 'המקרב הארוך', en: 'Adductor longus', fr: 'Long adducteur' } },
  { id: 'gracilis', code: 'Grac', muscle: 'gracilis', rollUp: 'adductors', depth: 'surface',
    name: { he: 'הדק', en: 'Gracilis', fr: 'Gracile' } },

  // ── Thigh
  { id: 'rectus-femoris', code: 'RF', muscle: 'rectus-femoris', rollUp: 'quads', depth: 'surface',
    name: { he: 'הישר הירכי', en: 'Rectus femoris', fr: 'Droit fémoral' } },
  { id: 'vastus-lateralis', code: 'VL', muscle: 'vastus-lateralis', rollUp: 'quads', depth: 'surface',
    name: { he: 'הרחב הצידי', en: 'Vastus lateralis', fr: 'Vaste latéral' } },
  { id: 'vastus-medialis', code: 'VM', muscle: 'vastus-medialis', rollUp: 'quads', depth: 'surface',
    name: { he: 'הרחב הפנימי', en: 'Vastus medialis', fr: 'Vaste médial' } },
  { id: 'vastus-intermedius', code: 'VI', muscle: 'vastus-intermedius', rollUp: 'quads', depth: 'deep',
    name: { he: 'הרחב האמצעי', en: 'Vastus intermedius', fr: 'Vaste intermédiaire' } },
  { id: 'biceps-femoris.long', code: 'BFlh', muscle: 'biceps-femoris', rollUp: 'hamstrings', depth: 'surface',
    name: { he: 'הדו-ראשי של הירך, הראש הארוך', en: 'Biceps femoris, long head', fr: 'Biceps fémoral, chef long' } },
  { id: 'biceps-femoris.short', code: 'BFsh', muscle: 'biceps-femoris', rollUp: 'hamstrings', depth: 'deep',
    name: { he: 'הדו-ראשי של הירך, הראש הקצר', en: 'Biceps femoris, short head', fr: 'Biceps fémoral, chef court' } },
  { id: 'semitendinosus', code: 'ST', muscle: 'semitendinosus', rollUp: 'hamstrings', depth: 'surface',
    name: { he: 'החצי-גידי', en: 'Semitendinosus', fr: 'Semi-tendineux' } },
  { id: 'semimembranosus', code: 'SM', muscle: 'semimembranosus', rollUp: 'hamstrings', depth: 'surface',
    name: { he: 'החצי-קרומי', en: 'Semimembranosus', fr: 'Semi-membraneux' } },

  // ── Lower leg
  { id: 'gastrocnemius.medial', code: 'GasM', muscle: 'gastrocnemius', rollUp: 'calves', depth: 'surface',
    name: { he: 'התאומים, הראש הפנימי', en: 'Gastrocnemius, medial head', fr: 'Gastrocnémien, chef médial' } },
  { id: 'gastrocnemius.lateral', code: 'GasL', muscle: 'gastrocnemius', rollUp: 'calves', depth: 'surface',
    name: { he: 'התאומים, הראש הצידי', en: 'Gastrocnemius, lateral head', fr: 'Gastrocnémien, chef latéral' } },
  { id: 'soleus', code: 'Sol', muscle: 'soleus', rollUp: 'calves', depth: 'deep',
    name: { he: 'הסוליאוס', en: 'Soleus', fr: 'Soléaire' } },
  { id: 'tibialis-anterior', code: 'TA', muscle: 'tibialis-anterior', rollUp: null, depth: 'surface',
    name: { he: 'השוקי הקדמי', en: 'Tibialis anterior', fr: 'Tibial antérieur' } },
] as const satisfies readonly RegionDef[]

export type RegionId = (typeof REGIONS)[number]['id']
export type RegionCode = (typeof REGIONS)[number]['code']

const BY_ID: ReadonlyMap<string, RegionDef> = new Map(REGIONS.map((r) => [r.id, r]))
const BY_CODE: ReadonlyMap<string, RegionDef> = new Map(REGIONS.map((r) => [r.code, r]))

/** All region ids, in atlas order. */
export const REGION_IDS: readonly RegionId[] = REGIONS.map((r) => r.id)

export const isRegionId = (id: string): id is RegionId => BY_ID.has(id)

/** The region's definition. Throws on an unknown id: ids are a closed set (X8). */
export function regionDef(id: string): RegionDef {
  const r = BY_ID.get(id)
  if (!r) throw new Error(`unknown anatomy region id: ${id}`)
  return r
}

export function regionByCode(code: string): RegionDef {
  const r = BY_CODE.get(code)
  if (!r) throw new Error(`unknown anatomy region code: ${code}`)
  return r
}

/** The v2 muscle a region counts toward (`null` = never counted). */
export const rollUpOf = (id: RegionId): MuscleId | null => regionDef(id).rollUp

/** The regions that roll up to a v2 muscle, in atlas order. */
export const regionsOfMuscle = (m: MuscleId): RegionId[] => REGIONS.filter((r) => r.rollUp === m).map((r) => r.id)
