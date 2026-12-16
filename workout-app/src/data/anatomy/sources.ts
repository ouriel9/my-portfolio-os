/**
 * The typed source table behind the regional work map (V3-SPEC §8.2, [reg §10]).
 *
 * `verified` says how far the research pass (9 December 2026) saw each source:
 * - 'abstract'  : the abstract or an index record (search-engine extract; PubMed / PMC full text was
 *                 not reachable then) [reg "V"];
 * - 'secondary' : only a secondary summary (blog, review) [reg "V2"];
 * - 'recalled'  : carried from the earlier dossiers or recalled, not re-checked [reg "R"].
 *
 * `recheck` records the build pass's spot-check (9 December 2026) of the sources behind every grade-A
 * and grade-B claim and every claim V3-SPEC §8.3 draws strongly. PubMed and PMC answered with a
 * bot-check page this pass, so the re-check used search-engine extracts of the abstracts; any change
 * it caused to a grade or a contested flag is named in the note and in `docs/v3-research/derived-lists.md`.
 *
 * Citations stay in English (they are bibliographic data). No percentages are stored anywhere in the
 * anatomy data (V3-SPEC §1 non-goals): `supports` says what a source shows in words.
 */

export type SourceKind =
  | 'longitudinal' // a training trial measuring growth
  | 'acute-imaging' // ultrasound / MRI after one session
  | 'hd-emg'
  | 'emg'
  | 'review'
  | 'anatomy'
  | 'registry'
  | 'method'

export interface SourceDef {
  /** 'Maeo S, et al.' or null when the research could not confirm the authors. */
  authors: string | null
  year: number
  title: string
  venue: string | null
  doi?: string
  pmid?: string
  pmcid?: string
  /** A link the region sheet can open externally. */
  url?: string
  kind: SourceKind
  /** Peer reviewed (false for a preprint, a thesis or a registry entry). */
  peerReviewed: boolean
  /** What the map uses it for, in words. */
  supports: string
  verified: 'abstract' | 'secondary' | 'recalled'
  /** The build pass's spot-check, when one was made. */
  recheck?: string
}

export const SOURCES = {
  // ── Chest
  ridao2020: {
    authors: 'Rodríguez-Ridao D, et al.', year: 2020,
    title: 'Effect of five bench inclinations on the electromyographic activity of the pectoralis major, anterior deltoid, and triceps brachii during the bench press exercise',
    venue: 'Int J Environ Res Public Health 17(19):7339', url: 'https://www.mdpi.com/1660-4601/17/19/7339',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Middle and lower pectoral activity is highest with a flat bench; clavicular activity peaks around a 30 degree incline; anterior deltoid activity rises with the angle.',
  },
  cabral2022: {
    authors: 'Cabral, et al.', year: 2022,
    title: 'Non-uniform excitation of the pectoralis major muscle during flat and inclined bench press exercises',
    venue: 'Scand J Med Sci Sports', pmid: '34644424', url: 'https://pubmed.ncbi.nlm.nih.gov/34644424/',
    kind: 'hd-emg', peerReviewed: true, verified: 'abstract',
    supports: 'High-density EMG: an incline shifts pectoral excitation toward the clavicular part.',
  },
  jek2022: {
    authors: null, year: 2022,
    title: 'Flat versus 45 degree incline bench press: surface EMG and acute panoramic ultrasound of the pectoralis major',
    venue: 'J Electromyogr Kinesiol 67:102722', pmid: '36334406', url: 'https://pubmed.ncbi.nlm.nih.gov/36334406/',
    kind: 'acute-imaging', peerReviewed: true, verified: 'abstract',
    supports: 'Acute regional response of the pectoralis major to flat and incline pressing (one session, not growth).',
    recheck: 'A secondary summary seen this pass reports similar acute swelling of the clavicular region after flat and incline pressing, so this source is read as contesting the incline shift rather than confirming it.',
  },
  chaves2020: {
    authors: 'Chaves SFN, et al.', year: 2020,
    title: 'Effects of horizontal and incline bench press on neuromuscular adaptations in untrained young men',
    venue: 'Int J Exerc Sci 13(6):859-872', pmid: '32922646', pmcid: 'PMC7449336',
    url: 'https://pmc.ncbi.nlm.nih.gov/articles/PMC7449336',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Eight weeks: the incline-only group gained the most thickness at the upper chest site (second intercostal space); the other sites did not differ between groups.',
    recheck: 'Confirmed: only one of the measured sites differed, thickness was measured in a subset of the participants, untrained men. Grade B and the contested flag on the angle stay.',
  },
  lancs2020s: {
    authors: null, year: 2020,
    title: 'Barbell incline press at 20, 32 and 43 degrees: pectoralis major activation (20 men)',
    venue: null, url: 'https://knowledge.lancashire.ac.uk/id/eprint/57283/',
    kind: 'emg', peerReviewed: false, verified: 'abstract',
    supports: 'Clavicular activation was higher above 32 degrees, highest at 43; contests the 30 degree optimum.',
  },
  saeterbakken2017: {
    authors: 'Saeterbakken AH, et al.', year: 2017,
    title: 'Bench press variations in competitive athletes',
    venue: 'J Hum Kinet', pmcid: 'PMC5504579', url: 'https://pmc.ncbi.nlm.nih.gov/articles/PMC5504579',
    kind: 'emg', peerReviewed: true, verified: 'recalled',
    supports: 'No pectoral head difference across bench angles in competitive lifters (used against a decline "lower chest" effect).',
  },
  glass1997: {
    authors: 'Glass SC, Armstrong T', year: 1997,
    title: 'Electromyographical activity of the pectoralis muscle during incline and decline bench presses',
    venue: 'J Strength Cond Res 11(3):163-167',
    kind: 'emg', peerReviewed: true, verified: 'recalled',
    supports: 'More lower pectoral activity in the decline than the incline press (seen only in secondary sources).',
  },
  coratella2020bp: {
    authors: 'Coratella G, et al.', year: 2020,
    title: 'Bench press variations: an electromyographic analysis in competitive bodybuilders',
    venue: 'Eur J Sport Sci',
    url: 'https://air.unimi.it/retrieve/dfa8b99f-2b6e-748b-e053-3a05fe0a3a96/EJSS_Bench%20Press%20EMG_Coratella%202019_.pdf',
    kind: 'emg', peerReviewed: true, verified: 'recalled',
    supports: 'Less anterior deltoid activity in the decline press than in the flat press (finding recalled; the paper exists).',
  },
  lauver2016: {
    authors: 'Lauver JD, Cayot TE, Scheuermann BW', year: 2016,
    title: 'Influence of bench angle on upper extremity muscular activation during bench press exercise',
    venue: 'Eur J Sport Sci 16(3):309-316', pmid: '25799093', url: 'https://pubmed.ncbi.nlm.nih.gov/25799093/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Anterior deltoid activity rises as the bench inclines.',
  },
  pecdeck2025: {
    authors: 'Pinto, et al.', year: 2025,
    title: 'Pectoralis major clavicular and sternocostal thicknesses increase similarly in response to one and three sets of pec deck training in untrained young men',
    venue: 'J Strength Cond Res 39(5):523-530', pmid: '40266636', url: 'https://pubmed.ncbi.nlm.nih.gov/40266636/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Twelve weeks of pec deck training grew the clavicular and sternocostal parts about equally.',
    recheck: 'Confirmed; the authors conclude the pec deck gave no regional hypertrophy. The sternocostal-over-clavicular level in the pec deck map is therefore graded C (reasoning) and drawn uniform by default.',
  },
  calatayud2015: {
    authors: 'Calatayud J, et al.', year: 2015,
    title: 'Bench press and push-up at comparable levels of muscle activity results in similar strength gains',
    venue: 'J Strength Cond Res', pmid: '24983847', url: 'https://pubmed.ncbi.nlm.nih.gov/24983847/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Push-ups and bench presses at matched activity gave similar strength gains.',
  },
  kikuchi2017: {
    authors: 'Kikuchi N, Nakazato K', year: 2017,
    title: 'Low-load bench press and push-up induce similar muscle hypertrophy and strength gain',
    venue: 'J Exerc Sci Fit', pmid: '29541130', url: 'https://pubmed.ncbi.nlm.nih.gov/29541130/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Push-ups and low-load bench presses gave similar chest and triceps growth.',
  },
  mckenzie2022: {
    authors: 'McKenzie A, et al.', year: 2022,
    title: 'Bench, bar, and ring dips: do kinematics and muscle activity differ?',
    venue: null, pmcid: 'PMC9603242', url: 'https://www.ncbi.nlm.nih.gov/pmc/articles/PMC9603242/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Dip EMG of the pectoralis major, triceps and anterior deltoid; no regional pectoral data.',
  },

  // ── Shoulders and upper back
  campos2020: {
    authors: 'Campos, et al.', year: 2020,
    title: 'Different shoulder exercises affect the activation of deltoid portions in resistance-trained individuals',
    venue: 'J Hum Kinet 75:5-14', pmcid: 'PMC7706677', url: 'https://pmc.ncbi.nlm.nih.gov/articles/PMC7706677',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'All three deltoid parts across pressing and raising: the anterior part is highest in the shoulder press; the middle part works nearly as hard in the press as in the lateral raise; anterior activity in the lateral raise is no higher than in the bench press.',
  },
  coratella2020lr: {
    authors: 'Coratella G, et al.', year: 2020,
    title: 'An electromyographic analysis of lateral raise variations and frontal raise in competitive bodybuilders',
    venue: 'Int J Environ Res Public Health 17(17):6015', url: 'https://www.mdpi.com/1660-4601/17/17/6015',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Lateral raise variants load the middle deltoid most; the anterior part is a minor contributor.',
  },
  larsen2025lr: {
    authors: 'Larsen S, et al.', year: 2025,
    title: 'Dumbbell versus cable lateral raises for lateral deltoid hypertrophy: an experimental study',
    venue: 'Front Physiol 16:1611468', doi: '10.3389/fphys.2025.1611468', pmcid: 'PMC12277279',
    url: 'https://www.frontiersin.org/journals/physiology/articles/10.3389/fphys.2025.1611468/full',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Trained lifters, eight weeks: dumbbell and cable lateral raises grew the lateral deltoid alike, proximally and distally.',
    recheck: 'Confirmed: Bayes factors support no difference at either site.',
  },
  saeterbakkenFimland2013: {
    authors: 'Saeterbakken AH, Fimland MS', year: 2013,
    title: 'Effects of body position and loading modality on muscle activity and strength in shoulder presses',
    venue: 'J Strength Cond Res', pmid: '23096062', url: 'https://pubmed.ncbi.nlm.nih.gov/23096062/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Dumbbells raise anterior deltoid activity, seated lowers middle deltoid activity, and a barbell raises triceps activity in the shoulder press.',
  },
  reinold2004: {
    authors: 'Reinold MM, et al.', year: 2004,
    title: 'Electromyographic analysis of the rotator cuff and deltoid musculature during common shoulder external rotation exercises',
    venue: 'J Orthop Sports Phys Ther', pmid: '15296366', url: 'https://pubmed.ncbi.nlm.nih.gov/15296366/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Prone horizontal abduction with full external rotation strongly activates the posterior deltoid and the posterior cuff.',
  },
  pullapart2022: {
    authors: null, year: 2022,
    title: 'Band pull-apart exercise: effects of movement direction and hand position on shoulder muscle activity',
    venue: 'Int J Sports Phys Ther', pmid: '35391860', url: 'https://pubmed.ncbi.nlm.nih.gov/35391860/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Posterior deltoid and scapular retractor activity in pull-aparts, a face pull analogue.',
  },
  franke2015: {
    authors: 'Franke RA, et al.', year: 2015,
    title: 'Posterior deltoid activity in the reverse pec deck compared with rows and pulldowns',
    venue: 'J Sports Med Phys Fitness', pmid: '24947920', url: 'https://pubmed.ncbi.nlm.nih.gov/24947920/',
    kind: 'emg', peerReviewed: true, verified: 'recalled',
    supports: 'The reverse fly activates the posterior deltoid more than rows and pulldowns.',
  },
  schoenfeld2013rf: {
    authors: 'Schoenfeld BJ, et al.', year: 2013,
    title: 'Effect of hand position on EMG activity of the posterior shoulder musculature during a horizontal abduction exercise',
    venue: 'J Strength Cond Res',
    url: 'https://scholars.nova.edu/en/publications/effect-of-hand-position-on-emg-activity-of-the-posterior-shoulder/',
    kind: 'emg', peerReviewed: true, verified: 'recalled',
    supports: 'A neutral grip raised posterior deltoid and infraspinatus activity in a machine reverse fly.',
  },
  ekstrom2003: {
    authors: 'Ekstrom RA, Donatelli RA, Soderberg GL', year: 2003,
    title: 'Surface electromyographic analysis of exercises for the trapezius and serratus anterior muscles',
    venue: 'J Orthop Sports Phys Ther', pmid: '12774999', url: 'https://pubmed.ncbi.nlm.nih.gov/12774999/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Which trapezius parts work in which shoulder exercises (background for the trapezius levels).',
  },

  // ── Back
  youdas2010: {
    authors: 'Youdas JW, et al.', year: 2010,
    title: 'Surface electromyographic activation patterns and elbow joint motion during a pull-up, chin-up, or perfect-pullup rotational exercise',
    venue: 'J Strength Cond Res', pmid: '21068680', url: 'https://pubmed.ncbi.nlm.nih.gov/21068680/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'The latissimus dorsi is the most active muscle in the pull-up; the lower trapezius works more in the pull-up and the biceps and pectoralis major more in the chin-up.',
  },
  doma2013: {
    authors: 'Doma K, et al.', year: 2013,
    title: 'Kinematic and electromyographic comparisons between chin-ups and lat-pull down exercises',
    venue: 'Sports Biomech', pmid: '24245055', url: 'https://pubmed.ncbi.nlm.nih.gov/24245055/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'The lat pulldown is close to the chin-up in kinematics and muscle activity.',
  },
  buonsenso2025: {
    authors: 'Buonsenso A, et al.', year: 2025,
    title: 'Electromyographic activity of back muscles during the lat pulldown with different grips and forearm orientations',
    venue: 'J Funct Morphol Kinesiol 10(3):345', url: 'https://www.mdpi.com/2411-5142/10/3/345',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Seven grip and trunk variants of the pulldown gave no latissimus activity difference.',
  },
  latcompart2014: {
    authors: null, year: 2014,
    title: 'Electromyographic assessment of isometric and dynamic activation characteristics of the latissimus dorsi',
    venue: null, pmid: '24735642', url: 'https://pubmed.ncbi.nlm.nih.gov/24735642/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'The latissimus dorsi has compartments with different activation (basis for the lat thirds, reasoning only).',
  },
  latfunct1995: {
    authors: null, year: 1995,
    title: 'Functional differentiation within latissimus dorsi',
    venue: null, pmid: '7498076', url: 'https://pubmed.ncbi.nlm.nih.gov/7498076/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Different parts of the latissimus dorsi respond differently to arm position (isometric EMG; basis for the lat thirds, reasoning only).',
  },
  nct07360236: {
    authors: null, year: 2026,
    title: 'Determining the effect of shoulder flexion angle on latissimus dorsi hypertrophy: lat pulldown versus lat row',
    venue: 'ClinicalTrials.gov registry', url: 'https://clinicaltrials.gov/study/NCT07360236',
    kind: 'registry', peerReviewed: false, verified: 'abstract',
    supports: 'A registered trial of upper versus lower lat growth; no results yet (re-check in 2027).',
  },
  padovan2025: {
    authors: 'Padovan, et al.', year: 2025,
    title: 'High-density surface EMG of prime movers in the narrow versus wide grip seated row',
    venue: 'J Hum Kinet', url: 'https://johk.pl/?p=9499',
    kind: 'hd-emg', peerReviewed: true, verified: 'abstract',
    supports: 'A narrow grip gave more latissimus activity; a wide grip more upper and middle trapezius and lateral deltoid activity.',
  },
  bourne2017: {
    authors: 'Bourne MN, et al.', year: 2017,
    title: 'Impact of the Nordic hamstring and hip extension exercises on hamstring architecture and morphology: implications for injury prevention',
    venue: 'Br J Sports Med 51(5):469-477', pmid: '27660368', url: 'https://pubmed.ncbi.nlm.nih.gov/27660368/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Ten weeks of loaded 45 degree hip extension grew the biceps femoris long head more than the Nordic curl; the semitendinosus grew similarly with both.',
    recheck: 'Confirmed for the biceps femoris long head and the semitendinosus. The semimembranosus result is not in the abstract (it came from the accepted manuscript), so the semimembranosus level in the back extension is graded C.',
  },
  jssm2021: {
    authors: null, year: 2021,
    title: '45 degree Roman-chair back extension versus Romanian deadlift versus back-extension machine: EMG in trained women',
    venue: 'J Sports Sci Med',
    kind: 'emg', peerReviewed: true, verified: 'recalled',
    supports: 'Erector and hamstring activity in back extension variants (authors not identified).',
  },
  deadliftreview2020: {
    authors: null, year: 2020,
    title: 'Electromyographic activity in deadlift exercise and its variants: a systematic review',
    venue: 'PLoS One', pmid: '32107499', url: 'https://pubmed.ncbi.nlm.nih.gov/32107499/',
    kind: 'review', peerReviewed: true, verified: 'abstract',
    supports: 'Deadlift EMG studies disagree on whether the erectors or the hamstrings dominate.',
  },
  lee2018: {
    authors: 'Lee S, et al.', year: 2018,
    title: 'An electromyographic and kinetic comparison of conventional and Romanian deadlifts',
    venue: 'J Exerc Sci Fit', pmid: '30662500', url: 'https://pubmed.ncbi.nlm.nih.gov/30662500/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Muscle activity and joint loads in the conventional and Romanian deadlift.',
  },
  coratella2022rdl: {
    authors: 'Coratella G, et al.', year: 2022,
    title: 'An electromyographic analysis of Romanian, step-Romanian, and stiff-leg deadlift',
    venue: null, pmcid: 'PMC8835508', url: 'https://www.ncbi.nlm.nih.gov/pmc/articles/PMC8835508/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Hamstring, gluteal and erector activity across Romanian deadlift variants.',
  },

  // ── Arms
  maeo2023: {
    authors: 'Maeo S, et al.', year: 2023,
    title: 'Triceps brachii hypertrophy is substantially greater after elbow extension training performed in the overhead versus neutral arm position',
    venue: 'Eur J Sport Sci 23(7):1240-1250', doi: '10.1080/17461391.2022.2100279', pmid: '35819335',
    url: 'https://pubmed.ncbi.nlm.nih.gov/35819335/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Twelve weeks, MRI: overhead cable extensions grew every triceps head more than pushdowns with the arms at the sides, the long head most; in the arms-at-sides condition the long head still grew more than the other heads.',
    recheck: 'Confirmed. The pushdown map therefore draws the triceps uniform by default: its lower long-head level is muscle-length reasoning (C).',
  },
  stasinaki2018: {
    authors: 'Stasinaki AN, et al.', year: 2018,
    title: 'Triceps pushdown versus overhead extension in novice women',
    venue: 'J Funct Morphol Kinesiol 3(2):28', url: 'https://www.mdpi.com/2411-5142/3/2/28',
    kind: 'longitudinal', peerReviewed: true, verified: 'recalled',
    supports: 'A small six-week trial in novice women found no clear difference between pushdowns and overhead extensions.',
  },
  wakahara2012: {
    authors: 'Wakahara T, et al.', year: 2012,
    title: 'Association between regional differences in muscle activation in one session of resistance exercise and in muscle hypertrophy after resistance training',
    venue: 'Eur J Appl Physiol', doi: '10.1007/s00421-011-2121-y', url: 'https://link.springer.com/doi/10.1007/s00421-011-2121-y',
    kind: 'acute-imaging', peerReviewed: true, verified: 'abstract',
    supports: 'Regional activation in one session tracked regional triceps growth (no along-muscle split is drawn from it: the exercise was not confirmed).',
  },
  kassiano2025: {
    authors: 'Kassiano W, et al.', year: 2025,
    title: 'Distinct muscle growth and strength adaptations after preacher and incline biceps curls',
    venue: 'Int J Sports Med 46(5):334-343', doi: '10.1055/a-2517-0509', pmid: '39809454',
    url: 'https://pubmed.ncbi.nlm.nih.gov/39809454/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Eight weeks in young women: incline curls grew the proximal elbow flexors more, preacher curls the distal elbow flexors more (biceps and brachialis measured together).',
    recheck: 'Confirmed (63 young women, ultrasound at three sites). Grade B stays; the split between the biceps heads stays reasoning (C).',
  },
  pedrosa2023: {
    authors: 'Pedrosa GF, et al.', year: 2023,
    title: 'Training in the initial range of motion promotes greater muscle adaptations than at final in the arm curl',
    venue: 'Sports 11(2):39', pmid: '36828324', pmcid: 'PMC9960616', url: 'https://pubmed.ncbi.nlm.nih.gov/36828324/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Preacher curls in the stretched half of the range grew the distal elbow flexors more than the shortened half.',
    recheck: 'Design confirmed (19 young women, preacher curl, one arm per condition); the distal result is seen in a later review citing it.',
  },
  zabaletaKorta2023: {
    authors: 'Zabaleta-Korta A, et al.', year: 2023,
    title: 'Regional hypertrophy: the effect of exercises at long and short muscle lengths in recreationally trained women',
    venue: 'J Hum Kinet 87:259-270', pmid: '37559762', url: 'https://pubmed.ncbi.nlm.nih.gov/37559762/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Exists; results not seen, so not used for any level.',
  },
  oliveira2009: {
    authors: 'Oliveira LF, et al.', year: 2009,
    title: 'Effect of the shoulder position on the biceps brachii EMG in different dumbbell curls',
    venue: 'J Sports Sci Med 8:24-29', url: 'https://jssm.org/jssm-08-24.xml-abst',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Biceps activity in standing, incline and preacher-style curls; the pattern along the muscle is similar in the standing and incline curls.',
  },
  bicepsheads1993: {
    authors: null, year: 1993,
    title: 'Further evidence of functional differentiation within biceps brachii',
    venue: null, pmid: '8404567', url: 'https://pubmed.ncbi.nlm.nih.gov/8404567/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'A longer biceps shifts activity toward the long head (in a supination task; basis for the head split, reasoning only).',
  },
  kleiber2015: {
    authors: 'Kleiber T, Kunz L, Disselhorst-Klug C', year: 2015,
    title: 'Muscular coordination of biceps brachii and brachioradialis in elbow flexion with respect to hand position',
    venue: 'Front Physiol 6:215', doi: '10.3389/fphys.2015.00215',
    url: 'https://www.frontiersin.org/articles/10.3389/fphys.2015.00215/full',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'The brachioradialis share of elbow flexion changed only with a pronated grip, not between neutral and supinated grips.',
  },
  coratella2023bc: {
    authors: 'Coratella G, Tornatore G, Longo S, et al.', year: 2023,
    title: 'Biceps brachii and brachioradialis excitation in biceps curl exercise: different handgrips, different synergy',
    venue: 'Sports 11(3):64', doi: '10.3390/sports11030064', pmid: '36976950', url: 'https://doi.org/10.3390/sports11030064',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Biceps activity is lower with a neutral grip than with a supinated grip.',
  },

  // ── Legs and hips
  maeoKeLp: {
    authors: 'Maeo S, et al.', year: 2026,
    title: 'Hypertrophic effects of single- versus multi-joint exercise: a direct comparison between knee extension and leg press',
    venue: 'Med Sci Sports Exerc (ahead of print)', doi: '10.1249/MSS.0000000000003957',
    url: 'https://www.fisiologiadelejercicio.com/wp-content/uploads/2026/02/hypertrophic_effects_of_single__versus_multi_joint.1002-1.pdf',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Within-person MRI: knee extension grew the rectus femoris far more than the leg press, which barely grew it; the vasti grew alike with both. The leg press also grew the gluteus maximus and adductor magnus (that part seen only in a secondary summary).',
    recheck: 'Rectus femoris and vasti result confirmed in the ahead-of-print extract; the gluteal and adductor result again only in a secondary summary, so those leg press levels stay C.',
  },
  larsen2025Le: {
    authors: 'Larsen S, et al.', year: 2025,
    title: 'The effects of hip flexion angle on quadriceps femoris muscle hypertrophy in the leg extension exercise',
    venue: 'J Sports Sci 43(2):210-221', pmid: '39699974', url: 'https://pubmed.ncbi.nlm.nih.gov/39699974/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Ten weeks, one leg each: a reclined seat (about 40 degrees of hip flexion) grew the rectus femoris more than an upright seat; the vastus lateralis grew alike.',
    recheck: 'Confirmed (22 untrained men). The upright seat still trains the rectus femoris; grade A for the leg extension stays.',
  },
  zabaletaKorta2021: {
    authors: 'Zabaleta-Korta A, Fernández-Peña E, Torres-Unda J, Garbisu-Hualde A, Santos-Concejero J', year: 2021,
    title: 'The role of exercise selection in regional muscle hypertrophy: a randomized controlled trial',
    venue: 'J Sports Sci 39(20):2298-2304', url: 'https://www.pubmed.ncbi.nlm.nih.gov/34743671/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Five weeks: leg extensions favoured the rectus femoris, Smith machine squats the vastus lateralis, by region.',
    recheck: 'Design and conclusion confirmed (exercise selection changed regional growth); the per-muscle direction is seen in later papers citing it.',
  },
  ejap2026SquatLe: {
    authors: 'Monte, et al.', year: 2026,
    title: 'Squat versus leg extension training: regional quadriceps hypertrophy (ten weeks, matched intensity)',
    venue: 'Eur J Appl Physiol', doi: '10.1007/s00421-026-06391-7', url: 'https://iris.univr.it/handle/11562/1201691',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Leg extension training grew the rectus femoris more; squat training grew the vastus lateralis more, particularly distally.',
    recheck: 'Confirmed at abstract level; first author identified as Monte.',
  },
  kojic2022: {
    authors: 'Kojić F, et al.', year: 2022,
    title: 'Does back squat exercise lead to regional hypertrophy among quadriceps femoris muscles?',
    venue: 'Int J Environ Res Public Health 19(23):16226', doi: '10.3390/ijerph192316226', pmcid: 'PMC9737272',
    url: 'https://mdpi.com/1660-4601/19/23/16226',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Seven weeks of parallel squats grew every quadriceps muscle; the effects were larger for the vastus medialis and lateralis than for the rectus femoris, but the between-muscle difference was not significant.',
    recheck: 'Does NOT support "squats do not train the rectus femoris" (the rectus femoris grew, with a small effect). Removed from the support of that claim; the squat rectus femoris level is marked contested. The squat stays grade A on the other trials.',
  },
  kubo2019: {
    authors: 'Kubo K, Ikebukuro T, Yata H', year: 2019,
    title: 'Effects of squat training with different depths on lower limb muscle volumes',
    venue: 'Eur J Appl Physiol 119:1933-1942', doi: '10.1007/s00421-019-04181-y', pmid: '31230110',
    url: 'https://link.springer.com/doi/10.1007/s00421-019-04181-y',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Full and half squats grew the knee extensors, adductors and gluteus maximus but not the rectus femoris or the hamstrings; full squats grew the adductors and gluteus maximus more.',
    recheck: 'Confirmed.',
  },
  plotkin2023: {
    authors: 'Plotkin DL, et al.', year: 2023,
    title: 'Hip thrust and back squat training elicit similar gluteus muscle hypertrophy and transfer similarly to the deadlift',
    venue: 'Front Physiol', doi: '10.3389/fphys.2023.1279170', pmid: '37877099', pmcid: 'PMC10593473',
    url: 'https://www.frontiersin.org/journals/physiology/articles/10.3389/fphys.2023.1279170/full',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Nine weeks: hip thrusts and squats grew the glutes alike; squats grew the quadriceps and adductors more; higher hip thrust EMG did not predict more growth.',
    recheck: 'Confirmed.',
  },
  contreras2015: {
    authors: 'Contreras B, et al.', year: 2015,
    title: 'A comparison of gluteus maximus, biceps femoris and vastus lateralis EMG activity in the back squat and barbell hip thrust',
    venue: 'J Appl Biomech 31(6):452-458', pmid: '26214739', url: 'https://pubmed.ncbi.nlm.nih.gov/26214739/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'The hip thrust activates the upper and lower gluteus maximus and the biceps femoris more than the squat; vastus lateralis activity is similar.',
  },
  attarieh2026: {
    authors: 'Attarieh, Nunes, et al.', year: 2026,
    title: 'Regional hypertrophy of the gluteal muscles is task-specific: differential responses to 10 weeks of hip extension versus hip abduction training',
    venue: 'J Strength Cond Res (ahead of print)', doi: '10.1519/JSC.0000000000005701', pmid: '42842490',
    url: 'https://pubmed.ncbi.nlm.nih.gov/42842490',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Ten weeks, one leg each, MRI: standing cable hip abduction gave proximal-dominant gluteus maximus growth and a small gluteus medius and minimus effect; hip extension gave more, distal-dominant gluteus maximus growth.',
    recheck: 'The regional result, seen only in a secondary summary during research, is now seen in an abstract extract. Grade B stays; the seated machine remains an extrapolation from the standing cable.',
  },
  selkowitz2016: {
    authors: 'Selkowitz DM, et al.', year: 2016,
    title: 'Superior versus inferior gluteus maximus activation across eleven exercises (fine-wire EMG)',
    venue: 'J Orthop Sports Phys Ther',
    url: 'https://brookbushinstitute.com/articles/comparison-electromyographic-activity-superior-inferior-portions-gluteus-maximus-muscle-common-therapeutic-exercises',
    kind: 'emg', peerReviewed: true, verified: 'secondary',
    supports: 'The upper gluteus maximus is more active than the lower part in abduction tasks.',
  },
  hipflexabd2025: {
    authors: null, year: 2025,
    title: 'Not all hip abductions are equal: the 45 degree paradox between gluteus medius and tensor fasciae latae',
    venue: 'Research Square (preprint)', url: 'https://www.researchsquare.com/article/rs-8523653/latest',
    kind: 'emg', peerReviewed: false, verified: 'abstract',
    supports: 'Seated abduction at different hip flexion angles changes the tensor fasciae latae share (preprint).',
  },
  rfess2019: {
    authors: null, year: 2019,
    title: 'Muscle activation in unilateral barbell exercises: rear-foot-elevated split squat, split squat and single-leg squat',
    venue: 'J Strength Cond Res', pmid: '29870422', url: 'https://pubmed.ncbi.nlm.nih.gov/29870422/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Gluteus medius and biceps femoris activity in the rear-foot-elevated split squat.',
  },
  maeo2021: {
    authors: 'Maeo S, et al.', year: 2021,
    title: 'Greater hamstrings muscle hypertrophy but similar damage protection after training at long versus short muscle lengths',
    venue: 'Med Sci Sports Exerc 53(4):825-837', pmid: '33009197', pmcid: 'PMC7969179',
    url: 'https://pubmed.ncbi.nlm.nih.gov/33009197/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Twelve weeks, one leg each: seated leg curls grew the whole hamstrings and each two-joint hamstring more than lying curls; the short head grew alike.',
    recheck: 'Confirmed.',
  },
  hegyi2018: {
    authors: 'Hegyi A, et al.', year: 2018,
    title: 'Region-dependent hamstrings activity in Nordic hamstring exercise and stiff-leg deadlift defined with high-density electromyography',
    venue: null, url: 'https://eprints.glos.ac.uk/8881/',
    kind: 'hd-emg', peerReviewed: true, verified: 'abstract',
    supports: 'Hamstring activity differs by region and exercise.',
  },
  hegyi2019: {
    authors: 'Hegyi A, et al.', year: 2019,
    title: 'High-density electromyography activity in various hamstring exercises',
    venue: null, url: 'https://eprints.glos.ac.uk/8862/',
    kind: 'hd-emg', peerReviewed: true, verified: 'abstract',
    supports: 'Nine hamstring exercises: the 45 degree hip extension was the only biceps-femoris-dominant one; leg curls showed lower distal semitendinosus activity.',
  },
  morin2025: {
    authors: 'Morin, Doguet, Nordez, Caillet, Lacourpaille', year: 2025,
    title: 'Minimal role of hamstring hypertrophy in strength transfer between Nordic hamstring and stiff-leg deadlift: a blinded randomized controlled trial',
    venue: 'J Strength Cond Res', url: 'https://www.epistemonikos.org/en/documents/fd467948825733462f2f9a4d03dc46a97db1f729',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: '3D ultrasound: both exercises grew the whole hamstrings; the stiff-leg deadlift favoured the semimembranosus, the Nordic the semitendinosus.',
    recheck: 'Whole-muscle result confirmed; the head-specific result was not visible in this pass\'s extract (the research pass saw it in the abstract). Kept, with that note.',
  },
  kinoshita2023: {
    authors: 'Kinoshita M, et al.', year: 2023,
    title: 'Triceps surae muscle hypertrophy is greater after standing versus seated calf-raise training',
    venue: 'Front Physiol 14:1272106', doi: '10.3389/fphys.2023.1272106', pmid: '38156065', pmcid: 'PMC10753835',
    url: 'https://www.frontiersin.org/articles/10.3389/fphys.2023.1272106/full',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Twelve weeks, MRI: knee-straight calf raises grew both gastrocnemius heads far more than seated ones; the soleus grew alike.',
    recheck: 'Confirmed.',
  },
  kassiano2023calf: {
    authors: 'Kassiano W, et al.', year: 2023,
    title: 'Greater gastrocnemius muscle hypertrophy after partial range of motion training performed at long muscle lengths',
    venue: 'J Strength Cond Res', pmid: '37015016', url: 'https://pubmed.ncbi.nlm.nih.gov/37015016/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Stretched-half calf raises on a leg press grew the gastrocnemius more than full-range ones.',
  },
  nunes2020: {
    authors: 'Nunes JP, et al.', year: 2020,
    title: 'Different foot positioning during calf training to induce portion-specific gastrocnemius muscle hypertrophy',
    venue: 'J Strength Cond Res 34(8):2347-2351', pmid: '32735428', url: 'https://www.pubmed.gov/32735428/',
    kind: 'longitudinal', peerReviewed: true, verified: 'abstract',
    supports: 'Foot angle changed which gastrocnemius head grew more (direction recalled, not re-checked).',
  },

  // ── Core
  escamilla2006: {
    authors: 'Escamilla RF, et al.', year: 2006,
    title: 'Electromyographic analysis of traditional and nontraditional abdominal exercises: implications for rehabilitation and training',
    venue: 'Phys Ther 86(5):656-671', pmid: '16649890', url: 'https://pubmed.ncbi.nlm.nih.gov/16649890/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'Hanging knee-ups were among the highest exercises for the upper and lower rectus abdominis and both obliques.',
  },
  gomirato2023: {
    authors: 'Gomirato, Grenier', year: 2023,
    title: 'Diagnostic ultrasound shows preferential activation of rectus abdominis segments with exercises targeting upper versus lower segments',
    venue: 'Int J Exerc Sci 16(1)', pmcid: 'PMC10824285', url: 'https://www.ncbi.nlm.nih.gov/pmc/articles/PMC10824285/',
    kind: 'acute-imaging', peerReviewed: true, verified: 'abstract',
    supports: 'Acute ultrasound suggests some segment bias in rectus abdominis activation.',
  },
  lessa2024: {
    authors: 'Lessa', year: 2024,
    title: 'Regional rectus abdominis hypertrophy after nine weeks of "upper" versus "lower" abdominal exercises in trained women',
    venue: 'Master\'s dissertation, UFMG', url: 'https://repositorio.ufmg.br//bitstreams/ab000156-31a6-433f-8329-250395b2300a/download',
    kind: 'longitudinal', peerReviewed: false, verified: 'abstract',
    supports: 'No regional rectus abdominis growth difference between "upper" and "lower" exercises.',
  },
  ra1993: {
    authors: null, year: 1993,
    title: 'Electromyographic analysis of four popular abdominal exercises',
    venue: 'J Athl Train', pmid: '16558218', url: 'https://pubmed.ncbi.nlm.nih.gov/16558218/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'No quadrant specificity of the rectus abdominis.',
  },
  plank2017: {
    authors: null, year: 2017,
    title: 'Comparison of four plank variations: activity of ten trunk and hip muscles',
    venue: null, pmid: '28922049', url: 'https://pubmed.ncbi.nlm.nih.gov/28922049/',
    kind: 'emg', peerReviewed: true, verified: 'abstract',
    supports: 'The floor plank is an isometric anti-extension hold led by the rectus abdominis.',
  },
  kavcic2004: {
    authors: 'Kavcic N, Grenier S, McGill SM', year: 2004,
    title: 'Quantifying tissue loads and spine stability while performing commonly prescribed low back stabilization exercises',
    venue: 'Spine',
    kind: 'emg', peerReviewed: true, verified: 'recalled',
    supports: 'The quadratus lumborum and the obliques carry lateral loads in side-bridge work.',
  },

  // ── Anatomy and method
  gray1918: {
    authors: 'Gray H', year: 1918,
    title: 'Anatomy of the Human Body, 20th edition (Lea & Febiger)',
    venue: null,
    kind: 'anatomy', peerReviewed: true, verified: 'recalled',
    supports: 'Attachments and fibre direction (public domain in the US); used where a level rests on fibre direction alone.',
  },
  ward2009: {
    authors: 'Ward SR, Eng CM, Smallwood LH, Lieber RL', year: 2009,
    title: 'Are current measurements of lower extremity muscle architecture accurate?',
    venue: 'Clin Orthop Relat Res 467(4):1074-1082', doi: '10.1007/s11999-008-0594-8',
    kind: 'anatomy', peerReviewed: true, verified: 'recalled',
    supports: 'Cadaver pennation angles of the four quadriceps heads: the drawn fibre angles of the quadriceps (3D only, no work level).',
  },
  holzbaur2005: {
    authors: 'Holzbaur KRS, Murray WM, Delp SL', year: 2005,
    title: 'A model of the upper extremity for simulating musculoskeletal surgery and analyzing neuromuscular control',
    venue: 'Ann Biomed Eng 33(6):829-840', doi: '10.1007/s10439-005-3320-7',
    kind: 'anatomy', peerReviewed: true, verified: 'recalled',
    supports: 'Modelling pennation of the deltoid parts and the triceps heads: the drawn fibre angles (3D only, no work level).',
  },
  garner2000: {
    authors: 'Garner BA, Pandy MG', year: 2000,
    title: 'The obstacle-set method for representing muscle paths in musculoskeletal models',
    venue: 'Comput Methods Biomech Biomed Engin 3(1):1-30',
    kind: 'anatomy', peerReviewed: true, verified: 'recalled',
    supports: 'Lines of action wrapped over smooth obstacles (the humeral head for the deltoid): the computed lengths only (3D, no work level).',
  },
  lieber1992: {
    authors: 'Lieber RL, Jacobson MD, Fazeli BM, Abrams RA, Botte MJ', year: 1992,
    title: 'Architecture of selected muscles of the arm and forearm: anatomy and implications for tendon transfer',
    venue: 'J Hand Surg Am 17(5):787-798',
    kind: 'anatomy', peerReviewed: true, verified: 'recalled',
    supports: 'Cadaver pennation of the forearm flexors and extensors (a few degrees to about 12): the drawn fibre angles of the two forearm groups (3D only, no work level).',
  },
  murray2000: {
    authors: 'Murray WM, Buchanan TS, Delp SL', year: 2000,
    title: 'The isometric functional capacity of muscles that cross the elbow',
    venue: 'J Biomech 33(8):943-952',
    kind: 'anatomy', peerReviewed: true, verified: 'recalled',
    supports: 'Elbow flexion moment arms of the biceps, the brachialis and the brachioradialis (the brachioradialis largest): the lines of action of the elbow flexors (3D only, no work level).',
  },
  johnson1994: {
    authors: 'Johnson G, Bogduk N, Nowitzke A, House D', year: 1994,
    title: 'Anatomy and actions of the trapezius muscle',
    venue: 'Clin Biomech 9(1):44-50',
    kind: 'anatomy', peerReviewed: true, verified: 'recalled',
    supports: 'The trapezius in three parts and the direction each pulls on the clavicle and the scapula: the drawn parts and their lines of action (3D only, no work level).',
  },
  inman1944: {
    authors: 'Inman VT, Saunders JB, Abbott LC', year: 1944,
    title: 'Observations on the function of the shoulder joint',
    venue: 'J Bone Joint Surg 26(1):1-30',
    kind: 'anatomy', peerReviewed: true, verified: 'recalled',
    supports: 'The scapulohumeral rhythm (about two degrees at the shoulder joint for one of the blade over the arc) and the moving axis of upward rotation: the scapula frames (3D only, no work level).',
  },
  mcclure2001: {
    authors: 'McClure PW, Michener LA, Sennett BJ, Karduna AR', year: 2001,
    title: 'Direct 3-dimensional measurement of scapular kinematics during dynamic movements in vivo',
    venue: 'J Shoulder Elbow Surg 10(3):269-277',
    kind: 'anatomy', peerReviewed: true, verified: 'recalled',
    supports: 'Bone-pin scapular upward rotation and posterior tilt through arm elevation: the amounts the scapula frames follow (3D only, no work level).',
  },
  pelland2026: {
    authors: 'Pelland JC, et al.', year: 2026,
    title: 'The resistance training dose response: meta-regressions exploring the effects of weekly volume and frequency on muscle hypertrophy and strength gains',
    venue: 'Sports Med 56(2):481-505', doi: '10.1007/s40279-025-02344-w',
    url: 'https://link.springer.com/article/10.1007/s40279-025-02344-w',
    kind: 'method', peerReviewed: true, verified: 'recalled',
    supports: 'Fractional set counting (direct 1, indirect 0.5) fit hypertrophy best: the volume credit rule.',
  },
  vigotsky2018: {
    authors: 'Vigotsky AD, et al.', year: 2018,
    title: 'Interpreting signal amplitudes in surface electromyography studies in sport and rehabilitation sciences',
    venue: 'Front Physiol 8:985', doi: '10.3389/fphys.2017.00985',
    url: 'https://www.frontiersin.org/articles/10.3389/fphys.2017.00985/full',
    kind: 'method', peerReviewed: true, verified: 'recalled',
    supports: 'EMG amplitude cannot be compared between muscles or sites: why levels are ordinal ranks within one exercise, not amounts.',
  },
} as const satisfies Record<string, SourceDef>

export type SourceKey = keyof typeof SOURCES

export const SOURCE_KEYS = Object.keys(SOURCES) as SourceKey[]

export const isSourceKey = (k: string): k is SourceKey => Object.prototype.hasOwnProperty.call(SOURCES, k)

export const sourceOf = (k: SourceKey): SourceDef => SOURCES[k]
