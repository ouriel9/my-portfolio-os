# Sources for the exercise and stretch cues

The non-obvious claims of the 3.2 cue review (D65), each with the source it rests on. The data
keeps only a URL list per exercise (`sources` in `docs/research/cues/<id>.json` and
`docs/research/exercises-*.json`, shown on the exercise page); this file says which claim each
source backs. Stretch items have no source field, so their notes are here only.

General references used throughout:
- Neumann DA. Kinesiology of the Musculoskeletal System, 3rd ed. Elsevier, 2017 (joint actions,
  scapulohumeral rhythm, muscle lines of action).
- Haff GG, Triplett NT (eds). Essentials of Strength Training and Conditioning, 4th ed. NSCA / Human
  Kinetics, 2016, ch. 15 (exercise technique).
- The muscle maps' own references, with DOIs: `src/data/anatomy/sources.ts`.

Names (D66): the Hebrew names follow Israeli coaching usage (verbal noun, equipment, position; the gym
loanwords סקוואט, דדליפט, פייס פול, היפ תראסט, קרוס אובר where they are the norm). The French names
follow French coaching references: F. Delavier, Guide des mouvements de musculation (Vigot), and the
exercise libraries of musculation.com (wikibody), docteur-fitness.com, superphysique.org and
coach-de-sport.com (e.g. "Oiseau à la poulie vis-à-vis", "Extension au banc à lombaires à 45°",
"Flexion latérale au banc à 45°", "Extension des mollets à la presse"). Stretch names follow
physiotherapy usage in each language: a stretch is named after the muscle it targets where that is
the usual name (gastrocnemius and soleus wall stretches, upper-trapezius stretch); the French names
are in `src/data/namesFr.ts`.

## Chest

### barbell-bench-press — Barbell Bench Press
- Grip wider than ~1.5x shoulder width raises anterior-shoulder injury risk; 1.5x is a safe upper limit — Green & Comfort 2007, Strength Cond J; https://doi.org/10.1519/00126548-200710000-00001
- Flat bench gives the highest sternocostal-pec activity; clavicular part peaks at a ~44° incline — Trebs 2010, J Strength Cond Res; https://doi.org/10.1519/JSC.0b013e3181ddfae7
- Flat vs 15–60° incline: front-delt share rises and 1RM falls as the bench rises — Rodríguez-Ridao 2020, Int J Environ Res Public Health; https://doi.org/10.3390/ijerph17197339
- Rep durations of ~0.5–8 s give similar hypertrophy, so the tempo is for control, not for growth — Schoenfeld 2015, Sports Med; https://doi.org/10.1007/s40279-015-0304-0
- Shoulder blades pinned, J-shaped bar path, touch on the lower sternum, elbows 45–70° — Nuckols, Stronger by Science "How to Bench"; https://www.strongerbyscience.com/how-to-bench/

### decline-barbell-bench-press — Decline Barbell Bench Press
- Lower-pec activity on a −15° decline is the same as flat; the decline does not isolate the lower chest — Lauver 2016, Eur J Sport Sci; https://pubmed.ncbi.nlm.nih.gov/25799093/
- Mid/lower pec more active on the flat bench than on the decline; upper pec less active on the decline — Barnett 1995, J Strength Cond Res; https://doi.org/10.1519/00124278-199511000-00003
- No pec difference between −25° and flat; less front-delt activity than on an incline — Saeterbakken 2017, J Hum Kinet; https://doi.org/10.1515/hukin-2017-0047
- Shorter bar travel on the decline (anatomy: the arm stays closer to the torso in the sagittal plane) — anatomy/mechanics; bench set-up per Nuckols, Stronger by Science "How to Bench"; https://www.strongerbyscience.com/how-to-bench/

### incline-barbell-bench-press — Incline Barbell Bench Press
- Upper-pec EMG peaks at 30° (not different from 15°/45°), drops at 60° while front delt rises; 1RM falls with the angle — Rodríguez-Ridao 2020, Int J Environ Res Public Health; https://doi.org/10.3390/ijerph17197339
- Clavicular-pec activity highest at ~44°; sternocostal highest flat — Trebs 2010, J Strength Cond Res; https://doi.org/10.1519/JSC.0b013e3181ddfae7
- 30°/45° incline > flat for upper pec in part of the concentric; −15° decline = flat for lower pec — Lauver 2016, Eur J Sport Sci; https://doi.org/10.1080/17461391.2015.1022605
- Training on a 44° incline grew the upper pec more than flat (8 weeks) — Chaves 2020, Int J Exerc Sci; https://pmc.ncbi.nlm.nih.gov/articles/PMC7449336
- Grip wider than ~1.5x shoulder width raises anterior-shoulder risk — Green & Comfort 2007, Strength Cond J; https://doi.org/10.1519/00126548-200710000-00001

### pec-deck — Pec Deck Fly
- Pec deck / machine fly classified as a pectoralis (sternal) isolation exercise — ExRx.net, Chest exercise list; https://exrx.net/Lists/ExList/ChestWt
- Pec deck reached ~98% of the bench press's pectoralis EMG (ACE-funded study, not peer reviewed; labelled as such in the notes) — ACE Certified News 2884, "Top 3 most effective chest exercises"; https://www.acefitness.org/certifiednewsarticle/2884/ace-sponsored-research-top-3-most-effective-chest-exercises/
- Twelve weeks of pec deck training thickened the clavicular and sternocostal parts about equally (1 vs 3 sets) — Pinto et al. 2025, J Strength Cond Res 39(5):523-530; https://pubmed.ncbi.nlm.nih.gov/40266636/
- Partial range at long muscle lengths appears at least as good for hypertrophy as full range — Wolf et al. 2023, Int J Strength Cond 3(1), meta-analysis; https://doi.org/10.47206/ijsc.v3i1.182
- Training at long muscle lengths favoured over short lengths for growth — Pedrosa et al. 2022, Eur J Sport Sci 22(8):1250-1260; https://doi.org/10.1080/17461391.2021.1927199
- Scapula held retracted so the adduction happens at the glenohumeral joint (protraction = serratus anterior / pectoralis minor taking over) — anatomy reasoning from muscle attachments and lines of action (Neumann 2017, shoulder complex chapter); no direct study, so worded as anatomy in the cues.

### incline-dumbbell-press — Incline Dumbbell Press
- Upper-pec EMG peaks at 30° (not different from 15°/45°); at 60° the front delt takes over — Rodríguez-Ridao 2020, Int J Environ Res Public Health; https://pmc.ncbi.nlm.nih.gov/articles/PMC7579505
- Clavicular-pec activity highest at ~44° — Trebs 2010, J Strength Cond Res; https://pubmed.ncbi.nlm.nih.gov/20512064/
- 30°/45° incline > flat for upper pec in part of the concentric — Lauver 2016, Eur J Sport Sci; https://pubmed.ncbi.nlm.nih.gov/25799093/
- 44° incline training grew the upper pec more than flat — Chaves 2020, Int J Exerc Sci; https://pmc.ncbi.nlm.nih.gov/articles/PMC7449336
- Dumbbells vs barbell: similar pec activity, less triceps, lower load — Saeterbakken 2011, J Sports Sci; https://pubmed.ncbi.nlm.nih.gov/21225489/

### dumbbell-bench-press — Dumbbell Bench Press
- Dumbbells: similar pec activity to a barbell, less triceps, more stabiliser (biceps) activity; lower load — Saeterbakken 2011, J Sports Sci; https://pubmed.ncbi.nlm.nih.gov/21225489/
- Arms vertical over the shoulders at the top, dumbbells close but not touching; lower to chest level with control — ACE Exercise Library "Dumbbell Bench Press"; https://www.acefitness.org/resources/everyone/exercise-library/13/dumbbell-bench-press/
- Squeezing the dumbbells together at the top adds no pec load (mechanics: the load is vertical, so it has no horizontal-adduction moment arm at the shoulder) — anatomy/mechanics, no EMG source
- Lowering path, elbow angle and touch point follow the barbell bench — Nuckols, Stronger by Science "How to Bench"; https://www.strongerbyscience.com/how-to-bench/

### parallel-bar-dip — Parallel Bar Dip
- Forward lean + elbows out a little = chest emphasis; upright torso + elbows in = triceps emphasis — ExRx.net, Chest Dip and Triceps Dip technique pages (technique source, no EMG trial); https://exrx.net/WeightExercises/PectoralSternal/BWChestDip ; https://exrx.net/WeightExercises/Triceps/ASTricepsDipSelf
- At the bottom of a bar dip the shoulder reached ~78° of extension, close to ~90% of the participants' maximal extension; depth to upper arms parallel is therefore the limit — McKenzie et al. 2022, Bench, bar, and ring dips: do kinematics and muscle activity differ?; https://pmc.ncbi.nlm.nih.gov/articles/PMC9603242/
- A 30° lean means ~30° less shoulder extension at the same humerus angle (shoulder extension = humerus angle from vertical − trunk lean) — geometry, no study.
- Shoulders down at the top, stop at parallel, full lockout — StrongLifts dips guide (kept from the original, coaching source); https://stronglifts.com/dips/
- Dropped: "the elbows internally rotate when they flare" (could not verify); replaced by a measurable cue (forearms vertical, 20–30° flare).

### push-up — Push-Up
- In the push-up the scapulae should move freely: retract on the way down, protract at the top (not pinned as on a bench) — ACE "Correct Cues for Scapular Motion"; https://www.acefitness.org/certifiednewsarticle/2384/correct-cues-for-scapular-motion/
- The "push-up plus" (extra protraction at the top) gives high serratus-anterior activity — Ludewig 2004, Am J Sports Med; https://pubmed.ncbi.nlm.nih.gov/14977678/
- A narrow hand base (hands under the shoulders) gives more pec and triceps activity than a wide base — Cogley 2005, J Strength Cond Res; https://pubmed.ncbi.nlm.nih.gov/16095413/
- Low-load push-ups and bench press gave similar hypertrophy and strength gains — Kikuchi 2017, J Exerc Sci Fit; https://pubmed.ncbi.nlm.nih.gov/29541130/
- Push-up and bench press at matched EMG load gave similar strength gains — Calatayud 2015, J Strength Cond Res; https://pubmed.ncbi.nlm.nih.gov/24983847/

### cable-crossover — High-to-Low Cable Crossover
- Lowest pectoralis segments most active when the arm moves down from a raised position and in adduction (fibre-direction rationale for high-to-low) — Paton & Brown 1994, J Electromyogr Kinesiol 4(3):161-169; https://pubmed.ncbi.nlm.nih.gov/20870556/
- Standing cable fly technique reference (slightly bent elbows held fixed, hands brought together in front) — ExRx.net, Cable Standing Fly; https://exrx.net/WeightExercises/PectoralSternal/CBStandingFly
- Bent-forward cable crossover reached ~93% of the bench press's pectoralis EMG (ACE-funded, not peer reviewed) — ACE Certified News 2884; https://www.acefitness.org/certifiednewsarticle/2884/ace-sponsored-research-top-3-most-effective-chest-exercises/
- Stance, cable set-up and "slight bend in the elbows" — NASM exercise library, Cable Crossover (kept from the original); https://www.nasm.org/exercise-library/cable-crossover
- No study has compared pulley heights on a cable fly; the regional (lower-fibre) emphasis is stated as fibre-direction reasoning, not as a growth result.
- No-protraction cue: protraction lets serratus anterior / pectoralis minor move the arm via the scapula instead of glenohumeral horizontal adduction — anatomy reasoning (lines of action), no direct study.

## Back

### pull-up — Pull-Up
- Lats are the most active muscle in the pull-up; lower trapezius higher in the pull-up, biceps and pectoralis major higher in the chin-up — Youdas 2010, J Strength Cond Res; doi:10.1519/JSC.0b013e3181f1598c; https://pubmed.ncbi.nlm.nih.gov/21068680/
- Hand orientation changes shoulder-arm EMG little; the pronated grip gave more middle-trapezius activity than the neutral grip — Dickie 2017, J Electromyogr Kinesiol 32:30-36; doi:10.1016/j.jelekin.2016.11.004; https://pubmed.ncbi.nlm.nih.gov/28011412/
- Wide-grip (and reverse-grip) pull-ups showed scapular kinematics associated with subacromial impingement risk — Prinold & Bull 2016, J Sci Med Sport; doi:10.1016/j.jsams.2015.08.002; https://pubmed.ncbi.nlm.nih.gov/26383875/
- Grips of 1, 1.5 and 2× biacromial width gave similar lat EMG; the widest grip was weakest (6RM, lat pull-down; applied to the pull-up by analogy) — Andersen 2014, J Strength Cond Res 28(4):1135-42; doi:10.1097/JSC.0000000000000232; https://pubmed.ncbi.nlm.nih.gov/24662157/
- Middle and inferior lat fibres are among the most effective shoulder adductors (cadaver moment arms) — Ackland 2008, J Anat 213(4):383-90; doi:10.1111/j.1469-7580.2008.00965.x; https://pubmed.ncbi.nlm.nih.gov/18691376/
- Arm overhead = scapula elevated and upwardly rotated; the pull = depression, downward rotation, retraction — Neumann, Kinesiology of the Musculoskeletal System, 3rd ed. 2017, ch. 5 (shoulder complex), anatomy only

### seated-cable-row — Seated Cable Row
- Narrow grip: more lat EMG (concentric and eccentric); wide grip: more upper and middle trapezius EMG (HD-sEMG, 14 trained men, 8RM) — Padovan 2025, J Hum Kinet; doi:10.5114/jhk/209550; https://doi.org/10.5114/jhk/209550
- Scapulae held retracted vs free to protract/retract: small EMG differences only (posterior deltoid concentric; middle trapezius and lats eccentric higher when fixed); the authors: choose by the scapular emphasis — Padovan, J Funct Morphol Kinesiol 11(1):6; doi:10.3390/jfmk11010006; https://pmc.ncbi.nlm.nih.gov/articles/PMC12821611/
- The seated row recruits the lats and biceps about as much as the pulldown and the middle trapezius/rhomboids more — Lehman 2004, Dyn Med 3:4; doi:10.1186/1476-5918-3-4; https://pmc.ncbi.nlm.nih.gov/articles/PMC449729/
- Locked knees tension the hamstrings, which tilt the pelvis posteriorly and flex the lumbar spine at the stretch — anatomy (hamstrings cross the hip and knee); no study cited
- Reach = scapular protraction around the thorax, not spinal flexion — Neumann, Kinesiology of the Musculoskeletal System, 3rd ed. 2017, ch. 5, anatomy only

### back-extension-45 — 45° Back Extension
- Neutral-spine 45° Roman chair back extension (hip ~90°, "back straight with a natural sway"): more gluteus maximus EMG than a seated back-extension machine, more biceps femoris than both RDL and machine, erector spinae no different among the three — Andersen 2021, J Sports Sci Med 20:181-187; https://doi.org/10.52082/jssm.2021.181
- 10 weeks of loaded 45° hip extension grew the biceps femoris long head more than the Nordic curl — Bourne 2017, Br J Sports Med 51(5):469-477; https://pubmed.ncbi.nlm.nih.gov/27660368/
- Roman chair: lumbar extensor EMG 18% higher with internal than external hip rotation, 25% higher with an accentuated lordosis — Mayer 2002, Arch Phys Med Rehabil 83(11):1543-6; https://pubmed.ncbi.nlm.nih.gov/12422322/
- Decision: this app's version is hip extension with a neutral spine (matches workMaps BACK_EXT 'hip-hinge' and the clip, spine flex 0); spinal flexion-extension over a higher pad is named as a different exercise.
- Arching past the straight line adds no hip extension, only lumbar hyperextension (facet loading) — anatomy reasoning.

### conventional-deadlift — Conventional Deadlift
- Sumo lifters: trunk and thigh 5–10° more vertical; conventional: ~25–40% more vertical bar travel and work; hip moments not different — Escamilla 2000, Med Sci Sports Exerc 32(7):1265-75; https://pubmed.ncbi.nlm.nih.gov/10912892/
- Sumo: more vastus medialis / lateralis and tibialis anterior EMG; conventional: more medial gastrocnemius — Escamilla 2002, Med Sci Sports Exerc 34(4):682-8; https://pubmed.ncbi.nlm.nih.gov/11932579/
- Deadlift EMG studies disagree on whether the erectors or the hamstrings lead — Martín-Fuentes 2020, PLoS One (systematic review); https://pubmed.ncbi.nlm.nih.gov/32107499/
- Conventional vs Romanian (RDL ~15° knee, to the floor): conventional more rectus femoris and gluteus maximus EMG, knee and ankle torque; biceps femoris EMG and hip torque not different — Lee 2018, J Exerc Sci Fit 16(3):87-93; https://pubmed.ncbi.nlm.nih.gov/30662500/
- Bar over mid-foot, shins to the bar, shoulder blades over the bar, push the floor — Rippetoe, Starting Strength (coaching source); https://startingstrength.com/training/the-deadlift-pushing-the-floor
- Hamstrings change length little (knee extends while hip extends), lats hold the bar back (shoulder extension), lumbar flexion shifts load to passive tissues — anatomy reasoning, no single study cited.

### lat-pulldown — Lat Pulldown
- A 30° trunk lean raised posterior-deltoid EMG versus upright wide grips; lat EMG did not differ across 7 grip/trunk variants — Buonsenso 2025, J Funct Morphol Kinesiol 10(3):345; doi:10.3390/jfmk10030345; https://www.mdpi.com/2411-5142/10/3/345
- Grip 1–2× biacromial width: similar lat, trapezius and infraspinatus EMG; the 2× grip had the lowest 6RM — Andersen 2014, J Strength Cond Res 28(4):1135-42; doi:10.1097/JSC.0000000000000232; https://pubmed.ncbi.nlm.nih.gov/24662157/
- Pronated grip gave more lat EMG than supinated; grip width had no meaningful effect — Lusk 2010, J Strength Cond Res; doi:10.1519/JSC.0b013e3181ddb0ab; https://pubmed.ncbi.nlm.nih.gov/20543740/
- Front-of-neck pulldown activated the lats more than behind-the-neck, which the authors advise against — Sperandei 2009, J Strength Cond Res; doi:10.1519/JSC.0b013e3181b8d30a; https://pubmed.ncbi.nlm.nih.gov/19855327/
- The lat pulldown is close to the chin-up in kinematics and muscle activity — Doma 2013, Sports Biomech; https://pubmed.ncbi.nlm.nih.gov/24245055/ (from the verified pool in src/data/anatomy/sources.ts)
- Middle and inferior lat fibres are among the most effective shoulder adductors — Ackland 2008, J Anat 213(4):383-90; doi:10.1111/j.1469-7580.2008.00965.x; https://pubmed.ncbi.nlm.nih.gov/18691376/

### barbell-bent-over-row — Barbell Bent-Over Row
- The standing bent-over row gave large symmetric back activation but the largest lumbar spine load of the rows tested (inverted row, bent-over row, one-arm standing cable row) — Fenwick, Brown & McGill 2009, J Strength Cond Res 23(2):350-8; doi:10.1519/JSC.0b013e3181942019; https://pubmed.ncbi.nlm.nih.gov/19197209/
- Bilateral free-weight rows: more erector spinae and multifidus activity than unilateral; unilateral: more external oblique — Saeterbakken 2015, Int J Sports Med 36(11):900-5; doi:10.1055/s-0034-1398646; https://pubmed.ncbi.nlm.nih.gov/26134664/
- Narrow grip / tucked elbows bias the lats, wide grip the trapezius (seated row, applied by analogy) — Padovan 2025, J Hum Kinet; doi:10.5114/jhk/209550; https://doi.org/10.5114/jhk/209550
- Torso angle sets the range: with the torso flatter the hanging arm starts in more shoulder flexion relative to the trunk, so the extension range is longer, and the lumbar moment grows with the horizontal lever — mechanics, no study cited
- Forearms cannot stay vertical at the touch point at a 45–60° lean (segment lengths) — docs/v3-requests/ana.md (Winter 2009 proportions)

### one-arm-dumbbell-row — One-Arm Dumbbell Row
- Unilateral rows raised external-oblique activity versus bilateral rows (the trunk resists rotation); bilateral rows raised erector spinae activity — Saeterbakken 2015, Int J Sports Med 36(11):900-5; doi:10.1055/s-0034-1398646; https://pubmed.ncbi.nlm.nih.gov/26134664/
- Middle and inferior lat fibres are among the most effective shoulder adductors; the lat runs from the humerus to the thoracolumbar fascia and iliac crest, so a sagittal pull with the elbow toward the hip follows its line — Ackland 2008, J Anat 213(4):383-90; doi:10.1111/j.1469-7580.2008.00965.x; https://pubmed.ncbi.nlm.nih.gov/18691376/ (line of action: Neumann 2017, anatomy)
- Tucked elbow / narrow grip biases the lats, flared elbow / wide grip the trapezius (seated row, applied by analogy) — Padovan 2025, J Hum Kinet; doi:10.5114/jhk/209550; https://doi.org/10.5114/jhk/209550
- Bench-supported technique, neutral spine, elbow along the body — NSCA exercise technique video, one-arm bent-over row; https://www.nsca.com/education/videos/exercise-technique-bent-over-rowsingle-arm/

## Shoulders

### cable-lateral-raise-bilateral — Dual Cable Lateral Raise
- Direct trial: cable (pulley aligned with the hand to give peak torque at peak adduction, i.e. the lengthened side delt) vs dumbbell lateral raises, 8 weeks, trained, within-subject — similar lateral deltoid growth — Larsen S et al. 2025, Front Physiol 16:1611468; https://doi.org/10.3389/fphys.2025.1611468
- Long-muscle-length partials favourable (knee extension, not the delt) — Pedrosa GF et al. 2022, Eur J Sport Sci; https://doi.org/10.1080/17461391.2021.1927199
- Partial vs full ROM meta-analysis (lengthened partials at least comparable) — Wolf M et al. 2023, Int J Strength Cond 3(1); https://doi.org/10.47206/ijsc.v3i1.182
- "Pouring" shifts work to the rear delt and upper trapezius — Coratella G et al. 2020, Int J Environ Res Public Health 17(17):6015; https://doi.org/10.3390/ijerph17176015
- Crossed low cables load the lower half most and the top least — mechanics (own estimate: pulleys ~1.55 m to the side at 0.14 m; cable lever on the shoulder ≈ 0.49 m with the arm down, ≈ 0.55 m at 45°, ≈ 0.31 m at 90°); no citation.

### face-pull — Face Pull
- Finish = rear-delt position: prone horizontal abduction at 100° abduction with full ER gave the highest posterior deltoid (88% MVIC) of 7 ER exercises; sidelying ER the highest infraspinatus / teres minor — Reinold MM et al. 2004, J Orthop Sports Phys Ther 34(7):385-394; https://doi.org/10.2519/jospt.2004.34.7.385
- Joint actions: posterior deltoid = glenohumeral horizontal abduction / extension; middle trapezius and rhomboids = scapular retraction; with the scapula held still all of the arm's travel is glenohumeral — Neumann DA 2017, Kinesiology of the Musculoskeletal System 3rd ed. (shoulder complex chapter); https://www.us.elsevierhealth.com/kinesiology-of-the-musculoskeletal-system-9780323287531.html (anatomical reasoning; no face-pull EMG study exists: PubMed "face pull electromyography" returns none)
- Moderate loads / 12–20 reps grow muscle as well as heavier loads (≥ ~30% 1RM) — Schoenfeld BJ et al. 2021, Sports 9(2):32; https://doi.org/10.3390/sports9020032

### cable-reverse-fly — Cable Reverse Fly
- Grip, machine reverse fly: neutral > pronated for posterior deltoid (mean EMG, p = 0.046; 95% CI 0.1–7.4% MVIC) and infraspinatus (p = 0.002; 3.7–13.6% MVIC) — Schoenfeld B et al. 2013, J Strength Cond Res 27(10):2644-2649; https://doi.org/10.1519/JSC.0b013e318281e1e9
- Grip, band pull-apart (opposite result for the rear delt): palm down highest posterior deltoid and upper trapezius; palm up highest infraspinatus and lower trapezius; diagonal-up direction highest for most muscles — Fukunaga T et al. 2022, Int J Sports Phys Ther 17(3):400-408; https://doi.org/10.26603/001c.33026
- Fly vs row for the rear delt: reverse pec deck > seated row and incline lat pulldown for posterior deltoid activation (12 trained men) — Franke RA et al. 2015, J Sports Med Phys Fitness 55(7-8):714-721; https://pubmed.ncbi.nlm.nih.gov/24947920/
- Scapula held still → the opening is pure glenohumeral horizontal abduction; retraction is rhomboids / middle trapezius work — Neumann DA 2017, Kinesiology of the Musculoskeletal System 3rd ed.; https://www.us.elsevierhealth.com/kinesiology-of-the-musculoskeletal-system-9780323287531.html (anatomy)
- Light loads / high reps — Schoenfeld BJ et al. 2021, Sports 9(2):32; https://doi.org/10.3390/sports9020032

### standing-overhead-press — Barbell Overhead Press
- The scapula upwardly rotates ~50° (and tilts posteriorly ~30°, rotates externally ~24°) during scapular-plane elevation; GH:ST 1.7:1 — McClure PW et al. 2001, J Shoulder Elbow Surg 10(3):269-277; https://doi.org/10.1067/mse.2001.112954
- During humeral elevation the clavicle elevates and retracts and the scapula upwardly rotates — the "shoulders rise slightly" at lockout — Ludewig PM et al. 2009, J Bone Joint Surg Am 91(2):378-389; https://doi.org/10.2106/JBJS.G.01483 (supporting, not in the content's source list)
- Barbell vs dumbbells, standing vs seated: dumbbells ~15% more anterior deltoid than a barbell standing; barbell ~39% more triceps; standing dumbbell 1RM ~7% below standing barbell — Saeterbakken AH, Fimland MS 2013, J Strength Cond Res 27(7):1824-1831; https://doi.org/10.1519/JSC.0b013e318276b873
- "Back and down" blocks the overhead position: without upward rotation the arm reaches vertical only with lumbar extension — kinesiology (Neumann 2017, shoulder complex), no study cited.
- Wide grip tilts the forearms and flares the elbows — mechanics.

### seated-dumbbell-shoulder-press — Seated Dumbbell Shoulder Press
- Seated vs standing dumbbells: medial deltoid ~15% and posterior deltoid ~24% lower seated; seated dumbbell 1RM ~10% higher than standing — Saeterbakken AH, Fimland MS 2013, J Strength Cond Res 27(7):1824-1831; https://doi.org/10.1519/JSC.0b013e318276b873
- Scapular upward rotation ~50° over full elevation (why the blades must not stay pinned back and down at lockout) — McClure PW et al. 2001, J Shoulder Elbow Surg 10(3):269-277; https://doi.org/10.1067/mse.2001.112954
- Backrest angle: anterior deltoid activity rises and the chest's share falls as the bench gets steeper (0–60° tested), supporting "a reclined backrest moves work to the chest" in direction only — Rodríguez-Ridao D et al. 2020, Int J Environ Res Public Health 17(19):7339; https://www.mdpi.com/1660-4601/17/19/7339 (from the anatomy source pool; the 70° threshold itself is practical, not measured)
- Elbows 20–30° forward (scapular plane) — anatomy (the scapula faces ~30–35° forward of the frontal plane; Neumann 2017).

### dumbbell-lateral-raise — Dumbbell Lateral Raise
- Humeral rotation (frontal-plane raises, 10 competitive bodybuilders): medial deltoid higher with neutral rotation than with external rotation (thumbs up), frontal raise or flexed elbow; internal rotation ("pouring") raised posterior deltoid, upper trapezius and triceps above all other variants; external rotation raised the anterior deltoid — Coratella G et al. 2020, Int J Environ Res Public Health 17(17):6015; https://doi.org/10.3390/ijerph17176015 (neutral vs internal for the medial deltoid not reported as different)
- Thumb-down (empty-can) elevation increases scapular internal rotation and anterior tipping, which decreases the subacromial (supraspinatus) outlet — Thigpen CA et al. 2006, Am J Sports Med 34(4):644-652; https://doi.org/10.1177/0363546505281797
- Dumbbell vs cable lateral raise, 8 weeks, trained lifters, within-subject: similar lateral deltoid growth (BF 0.22–0.27 for no difference) — Larsen S et al. 2025, Front Physiol 16:1611468; https://doi.org/10.3389/fphys.2025.1611468
- Scapular upward rotation during scapular-plane elevation (~50° over the full arc; GH:ST 1.7:1) — McClure PW et al. 2001, J Shoulder Elbow Surg 10(3):269-277; https://doi.org/10.1067/mse.2001.112954
- Load curve (zero at the bottom, maximum with the arm horizontal) — mechanics: the dumbbell's lever on the shoulder = arm length × sin(abduction); no citation needed.

## Arms

### rope-triceps-pushdown — Rope Triceps Pushdown
- The long head crosses the shoulder and extends it (so it is short with the arm at the side) — Landin, Thompson & Jackson 2018, Functions of the triceps brachii in humans: a review, J Clin Med Res 10(4):290-293; https://pubmed.ncbi.nlm.nih.gov/29511416/
- Overhead extensions grew the triceps ~1.4× (long head ~1.5×) more than pushdowns over 12 weeks; with pushdowns the long head still grew the most of the three heads — Maeo et al. 2023, Eur J Sport Sci 23(7):1240-1250; https://doi.org/10.1080/17461391.2022.2100279
- Pushdown technique: elbows fixed at the sides, push to full extension — ExRx.net, Cable Pushdown; https://exrx.net/WeightExercises/Triceps/CBPushdown
- Hypertrophy is similar across a wide range of loads and rep ranges (so adding reps before weight is a valid progression) — Schoenfeld et al. 2021, Sports 9(2):32; https://doi.org/10.3390/sports9020032
- Forward elbow drift = shoulder extension (lats, teres major join); flare = shoulder adduction — anatomy reasoning, no direct study.
- Resistance profile (cable moment arm about the elbow 0.31 m at 60–90°, 0.20 m at 120°, 0.14 m near lockout) — computed on the app's own clip geometry, not a published study; the note says only "most around parallel, less at lockout".

### overhead-cable-triceps-extension — Overhead Cable Triceps Extension
- Overhead cable extensions grew the long head ~1.5× and the whole triceps ~1.4× more than pushdowns over 12 weeks — Maeo et al. 2023, Eur J Sport Sci 23(7):1240-1250; https://doi.org/10.1080/17461391.2022.2100279
- The long head originates on the infraglenoid tubercle and extends the shoulder, so shoulder flexion lengthens it — Landin et al. 2018, J Clin Med Res 10(4):290-293; https://pubmed.ncbi.nlm.nih.gov/29511416/
- Training at long muscle lengths favoured for growth (basis for the slow return and the pause in the stretch) — Pedrosa et al. 2022, Eur J Sport Sci 22(8):1250-1260; https://doi.org/10.1080/17461391.2021.1927199
- Exercise listed as a cable triceps extension variant — ExRx.net, Arm exercise list; https://exrx.net/Lists/ExList/ArmWt
- Pulley at chest height, not head height: a cable resists elbow extension in proportion to its perpendicular distance from the elbow; on the clip's pose a 1.8 m pulley loses all elbow torque past ~124° of flexion — computed geometry (moment arms in the tech block), no published study; the cue says this as mechanics, without a citation.
- Lumbar arch substitutes for shoulder flexion and shortens the long head — anatomy reasoning, no direct study.

### seated-dumbbell-curl — 65° Incline Dumbbell Curl
- Long head starts on the supraglenoid tubercle and also flexes the shoulder, so shoulder extension lengthens it — Landin 2017, J Clin Med Res 9(8):667 (review); https://pubmed.ncbi.nlm.nih.gov/28725314/
- Incline curl (trunk reclined, arm hanging = shoulder hyperextension) keeps biceps activity high through the whole range like the standing curl; the authors attribute the long-head stretch to the shoulder position — Oliveira 2009, J Sports Sci Med 8:24; https://www.jssm.org/jssm-08-24.xml-Fulltext
- Incline curls grew the proximal elbow flexors more, preacher curls the distal (63 women, 8 weeks, ultrasound) — Kassiano 2025, Int J Sports Med 46(5):334; https://pubmed.ncbi.nlm.nih.gov/39809454/
- Supinated grip: biceps +12% vs neutral in bodybuilders — Coratella 2023, Sports 11(3):64; https://pubmed.ncbi.nlm.nih.gov/36976950/
- Lengthened-range training grew the distal biceps more (dumbbell preacher curl) — Pedrosa 2023, Sports 11(2):39; https://doi.org/10.3390/sports11020039
- Scapula rolling forward off the pad reduces the shoulder extension (and the long-head stretch): anatomy reasoning, no citation.

### seated-hammer-curl — 65° Incline Hammer Curl
- Neutral grip vs supinated: biceps −12%, brachioradialis −6% (not higher), front delt +9% — Coratella 2023, Sports 11(3):64 (10 competitive bodybuilders); https://pubmed.ncbi.nlm.nih.gov/36976950/
- Brachioradialis share of elbow flexion changed only with a pronated grip, not between neutral and supinated; biceps unchanged — Kleiber 2015, Front Physiol 6:215; https://doi.org/10.3389/fphys.2015.00215
- Brachioradialis has the largest elbow-flexion moment arm (average peak 7.7 cm) despite a small PCSA — Murray 2000, J Biomech 33(8):943; https://pubmed.ncbi.nlm.nih.gov/10828324/
- Brachialis inserts on the ulna, so forearm rotation changes neither its length nor its lever — Neumann 2017, Kinesiology of the Musculoskeletal System, 3rd ed. (elbow and forearm chapter); anatomy.
- Incline position (arm hanging behind the trunk) keeps elbow-flexor activity high through the whole range — Oliveira 2009, J Sports Sci Med 8:24; https://www.jssm.org/jssm-08-24.xml-Fulltext
- Not supported and removed: "the neutral grip gives the brachioradialis its best leverage / shifts work to it". Marcolin 2018 (PeerJ) compared EZ, straight-bar and dumbbell curls and did not test a hammer grip.

### preacher-curl-machine — Machine Preacher Curl
- Initial (lengthened) range 0–68° vs final 68–135° of a seated dumbbell preacher curl: greater distal biceps CSA (70% of humerus length) and 1RM gain, similar mid-arm (50%) — Pedrosa 2023, Sports 11(2):39 (19 untrained women, within-subject); https://pubmed.ncbi.nlm.nih.gov/36828324/
- Preacher curls grew the distal elbow flexors more, incline curls the proximal (63 women, 8 weeks) — Kassiano 2025, Int J Sports Med 46(5):334; https://pubmed.ncbi.nlm.nih.gov/39809454/
- Full ROM and initial-range partials beat final-range partials for distal biceps / brachialis growth — Kassiano 2023, J Strength Cond Res 37(5):1135; https://pubmed.ncbi.nlm.nih.gov/36662126/
- Free-weight (dumbbell) preacher curl: high biceps activity only early in the lift (extended elbow), less toward full flexion — Oliveira 2009, J Sports Sci Med 8:24; https://www.jssm.org/jssm-08-24.xml-Fulltext
- Supinated grip gives the highest biceps activity — Coratella 2023, Sports 11(3):64; https://doi.org/10.3390/sports11030064
- Softened: the old "the biceps tendon is most vulnerable at the stretched bottom / dropping into lockout is the classic injury" claim was not verified; now only "a fast drop loads the joint and the stretched muscle at once".

### barbell-curl — Barbell Curl
- Supinated grip gives the highest biceps activity (+12% vs neutral, +19% vs pronated; front delt higher with neutral / pronated grips) — Coratella 2023, Sports 11(3):64 (10 competitive bodybuilders); https://doi.org/10.3390/sports11030064
- EZ vs straight bar: similar biceps and brachioradialis EMG (both above the dumbbell curl), so the choice is comfort — Marcolin 2018, PeerJ 6:e5165; https://doi.org/10.7717/peerj.5165
- Training the initial (lengthened) half, 0–68°, of a preacher curl grew the distal biceps (70% of humerus length) and the 1RM more than the final half — Pedrosa 2023, Sports 11(2):39; https://pubmed.ncbi.nlm.nih.gov/36828324/
- Full ROM and initial-range partials beat final-range partials for distal biceps / brachialis growth — Kassiano 2023, J Strength Cond Res 37(5):1135; https://pubmed.ncbi.nlm.nih.gov/36662126/
- The standing dumbbell curl keeps biceps activity high through the whole range (up to 95% of max RMS late in the lift) — Oliveira 2009, J Sports Sci Med 8:24; https://www.jssm.org/jssm-08-24.xml-Fulltext
- Resistance curve (heaviest with the forearm horizontal, near zero at the straight-arm bottom) and wrist-curl lever shortening: mechanics, no citation.

### lying-ez-bar-skull-crusher — EZ-Bar Skull Crusher
- Lying triceps extension technique: upper arms fixed, bar lowered toward the forehead/head by bending the elbows only — ExRx.net, Barbell Lying Triceps Extension; https://exrx.net/WeightExercises/Triceps/BBLyingTriExt
- General lying triceps extension technique (coaching reference kept from the original entry) — ACE exercise library, Lying barbell triceps extensions; https://acefitness.org/resources/everyone/exercise-library/36/lying-barbell-triceps-extensions
- Long head also extends the shoulder, so a 100–110° shoulder angle lengthens it more than vertical arms — Landin et al. 2018, J Clin Med Res 10(4):290-293; https://pubmed.ncbi.nlm.nih.gov/29511416/
- Overhead (long-head-lengthened) training grew the triceps ~1.4× more than arms-at-the-sides training; the skull crusher sits partway between — Maeo et al. 2023, Eur J Sport Sci; https://pubmed.ncbi.nlm.nih.gov/35819335/
- Tilted arms keep the triceps loaded at the top (the bar no longer balances over a locked elbow) — mechanics reasoning, no study.
- Dropped sources: Wikipedia, bodybuilding.com, muscleandstrength.com (not authoritative).

## Legs

### leg-press — 45° Leg Press
- Knee flexion ROM ~5–100° vs maximal individual ROM: similar quadriceps hypertrophy in trained lifters (8 weeks, within-person) — Larsen 2025, J Sports Sci 43(10):986-994; https://pubmed.ncbi.nlm.nih.gov/40113586/
- Leg press did not grow the rectus femoris (knee extension did); it grew the gluteus maximus (+15%) and adductor magnus; vasti alike — Kinoshita, Maeo et al. 2026, Med Sci Sports Exerc 58(7):1566-1580; https://pubmed.ncbi.nlm.nih.gov/41630124/
- High foot placement: more gluteus maximus EMG; low: more rectus femoris / vastus lateralis EMG at heavy loads — Da Silva 2008, J Strength Cond Res 22(4):1059-1065; https://pubmed.ncbi.nlm.nih.gov/18545207/
- Foot angle changed nothing; high vs low placement gave no difference in knee forces; the squat had more quad EMG than either leg press — Escamilla 2001, Med Sci Sports Exerc 33(9):1552-1566; https://pubmed.ncbi.nlm.nih.gov/11528346/
- EMG evidence on leg-press kinematic variants is not compelling (few studies agree) — Martín-Fuentes 2020, Int J Environ Res Public Health 17(13):4626; https://pubmed.ncbi.nlm.nih.gov/32605065/
- The leg press produced among the highest intrathoracic pressures (105–130 mmHg range, with deadlift and box lift) — Blazek 2019, Biol Sport 36(4):373-386; https://pubmed.ncbi.nlm.nih.gov/31938009/

### leg-press-calf-raise — Leg Press Calf Raise
- Leg-press calf raises, 8 weeks: lengthened half (−25° to 0°) grew the medial gastrocnemius +15.2% vs +6.7% full ROM and +3.4% upper half; lateral head: lengthened > upper half, vs full ns (p = 0.06) — Kassiano 2023, J Strength Cond Res 37(9):1746-1753; https://pubmed.ncbi.nlm.nih.gov/37015016/
- Knee-straight calf raises grew both gastrocnemius heads (12.4% / 9.2%) far more than seated knee-90° raises (1.7% / 0.6%); soleus alike — Kinoshita 2023, Front Physiol 14:1272106; https://pubmed.ncbi.nlm.nih.gov/38156065/
- Toes out favoured medial-head growth, toes in lateral-head growth (leg-press calf raises) — Nunes 2020, J Strength Cond Res 34(8):2347-2351; https://pubmed.ncbi.nlm.nih.gov/32735428/
- The stretch-shortening rebound decays with a pause (half-life ~0.85 s; bench press) — Wilson 1991, Med Sci Sports Exerc 23(3):364-370; https://pubmed.ncbi.nlm.nih.gov/2020276/

### leg-extension — Leg Extension
- Reclined seat (40° hip flexion) grew the rectus femoris more than upright (90°); vastus lateralis alike — Larsen 2025, J Sports Sci 43(2):210-221; https://pubmed.ncbi.nlm.nih.gov/39699974/
- Knee extension grew the rectus femoris; the leg press did not (12 weeks, MRI, within-person) — Kinoshita, Maeo et al. 2026, Med Sci Sports Exerc 58(7):1566-1580; https://pubmed.ncbi.nlm.nih.gov/41630124/
- Leg-extension partials at 100–65° of knee flexion grew some thigh regions more than 65–30° and (at 70% femur length) more than full ROM — Pedrosa 2022, Eur J Sport Sci 22(8):1250-1260; https://pubmed.ncbi.nlm.nih.gov/33977835/
- To minimize patellofemoral stress, knee extension (variable resistance) from 90° to 45° — Powers 2014, J Orthop Sports Phys Ther 44(5):320-327; https://pubmed.ncbi.nlm.nih.gov/24673446/

### seated-leg-curl — Seated Leg Curl
- Seated (hip ~90°) vs prone (hip ~30°) leg curl, 12 wk, one leg each: hamstring volume +14% vs +9%; two-joint hamstrings grew more, the one-joint short head alike (+10% vs +9%) — Maeo 2021, Med Sci Sports Exerc 53(4):825-837; https://pubmed.ncbi.nlm.nih.gov/33009197/
- Two-joint hamstrings operate at longer lengths with the hip flexed (OpenSim modelling; machine hip angles 90° vs 30°, knee range 0–90°) — Maeo 2021 full text; https://pmc.ncbi.nlm.nih.gov/articles/PMC7969179
- Gastrocnemius knee-flexion moment depends on ankle and knee angle; greatest with the knee straight, little at 90° — Li 2002, J Electromyogr Kinesiol 12(5):385-390; https://pubmed.ncbi.nlm.nih.gov/12223171/
- Ankle plantarflexed vs dorsiflexed in the prone curl: no difference in hamstring EMG, biceps femoris long head thickness or torque over 10 wk; the dorsiflexed leg lifted more total volume — Cadeo 2023, Eur J Sport Sci 23(11):2200-2209; https://pubmed.ncbi.nlm.nih.gov/37194431/
- Return the lever until the knees are straight — ExRx, Lever Seated Leg Curl; https://exrx.net/WeightExercises/Hamstrings/LVSeatedLegCurl
- Leaning forward from the hips = more hip flexion = longer two-joint hamstrings: stated as anatomy only (no leg-curl study of trunk lean found).

### lying-leg-curl — Lying Leg Curl
- Prone curl on an angled machine (hip ~30°) grew the hamstrings less than the seated curl (+9% vs +14%); the short head grew alike — Maeo 2021, Med Sci Sports Exerc 53(4):825-837; https://pubmed.ncbi.nlm.nih.gov/33009197/
- Ankle position did not change hamstring EMG or biceps femoris long head growth; the dorsiflexed leg lifted more volume — Cadeo 2023, Eur J Sport Sci 23(11):2200-2209; https://pubmed.ncbi.nlm.nih.gov/37194431/
- Gastrocnemius helps knee flexion mostly near full knee extension, little at 90° — Li 2002, J Electromyogr Kinesiol 12(5):385-390; https://pubmed.ncbi.nlm.nih.gov/12223171/
- Lower the lever until the knees are straight — ExRx, Lever Lying Leg Curl; https://exrx.net/WeightExercises/Hamstrings/LVLyingLegCurl
- Buttocks rising = hip flexion, which lengthens the two-joint hamstrings at the hip and eases the shortened top; rectus femoris stretched across hip and knee in prone knee flexion: stated as anatomy only.

### hip-abduction-machine — Seated Hip Abduction
- Abductor machine: gluteus medius > TFL activity, and the highest gluteus medius:TFL ratio vs side-lying abduction and clamshell — de Almeida Paz 2022, J Bodyw Mov Ther 30:160-167; https://pubmed.ncbi.nlm.nih.gov/35500965/
- Seated machine abduction at 45°, 90°, 135° hip flexion (135° = trunk leaned forward): TFL EMG lower at 135°; gluteus medius peak unchanged, mean slightly lower than at 45°; gluteus maximus not measured — de Farias 2026, Sci Rep; https://www.nature.com/articles/s41598-026-69830-7
- Upper gluteus maximus more active than the lower part in abduction / external-rotation tasks (fine-wire EMG) — Selkowitz 2016, J Orthop Sports Phys Ther 46(9):794-799; https://pubmed.ncbi.nlm.nih.gov/27494053/
- Standing cable abduction, 10 wk: proximal (upper) gluteus maximus growth — Attarieh 2026, J Strength Cond Res (ahead of print); https://pubmed.ncbi.nlm.nih.gov/42842490/
- Dropped: "leaning forward biases the upper glutes" (the only machine study did not measure the gluteus maximus).

### hip-adduction-machine — Seated Hip Adduction
- Posterior adductor magnus is a hip extensor in any hip position; other adductors flex or extend depending on hip angle — Neumann 2010, J Orthop Sports Phys Ther 40(2):82-94; https://pubmed.ncbi.nlm.nih.gov/20118525/
- Full squats grew the adductors more than half squats — Kubo 2019, Eur J Appl Physiol 119:1933-1942; https://pubmed.ncbi.nlm.nih.gov/31230110/
- Adduction strength < 80% of abduction: 17× adductor-strain risk (NHL players) — Tyler 2001, Am J Sports Med 29(2):124-128; https://pubmed.ncbi.nlm.nih.gov/11292035/
- Acute adductor longus injuries: rapid activation during rapid lengthening — Serner 2019, Br J Sports Med 53(3):158-164; https://pubmed.ncbi.nlm.nih.gov/30006458/
- Seated machine technique — ExRx, Lever Seated Hip Adduction; https://exrx.net/WeightExercises/HipAdductors/LVSeatedHipAdduction

### barbell-back-squat — Barbell Back Squat
- High bar: more knee flexion, less hip flexion, more upright torso, more quad EMG; low bar: more hip flexion and forward lean, more erector / adductor / glute EMG — Glassbrook 2017, J Strength Cond Res 31(9):2618-2634; https://pubmed.ncbi.nlm.nih.gov/28570490/
- Full squats (~140° knee flexion) vs half (90°): more gluteus maximus and adductor growth, knee extensors alike, rectus femoris and hamstrings did not grow — Kubo 2019, Eur J Appl Physiol 119:1933-1942; https://doi.org/10.1007/s00421-019-04181-y
- Blocking forward knee travel raised hip torque from 28 to 303 N·m and increased trunk lean ("knees may need to move slightly past the toes") — Fry 2003, J Strength Cond Res 17(4):629-633; https://pubmed.ncbi.nlm.nih.gov/14636100/
- Squats produce the highest intra-abdominal pressure of the lifts studied (>200 mmHg) with a breath-hold — Blazek 2019, Biol Sport 36(4):373-386; https://pubmed.ncbi.nlm.nih.gov/31938009/
- Rest 2–3 min built more strength and size than 1 min in trained men — Schoenfeld 2016, J Strength Cond Res (existing source); https://pubmed.ncbi.nlm.nih.gov/26605807/

### romanian-deadlift — Romanian Deadlift
- Of leg curl, good morning, glute-ham raise and RDL (85% 1RM), the RDL had the highest eccentric BF, ST and SM activity; ST > BF in all — McAllister 2014, J Strength Cond Res 28(6):1573-80; https://digitalcommons.memphis.edu/facpubs/9934/
- RDL with ~15° knee flexion: same BF EMG and hip torque as the conventional deadlift; the conventional had more gluteus maximus and rectus femoris EMG — Lee 2018, J Exerc Sci Fit 16(3):87-93; https://pubmed.ncbi.nlm.nih.gov/30662500/ (note: their RDL touched the floor, so it does NOT support the mid-shin end point)
- End point = where the pelvis stops tipping forward (hamstring length), typically mid-shin — anatomy reasoning (biarticular hamstrings; knee held fixed), not from a study.
- Knee bending more during the descent slackens the hamstrings at the knee and shifts work to the quads — anatomy reasoning.
- RDL technique (start from the top, hips back, bar on the thighs) — NSCA Kinetic Select; https://www.nsca.com/education/articles/kinetic-select/romanian-deadlift-rdl/

### bulgarian-split-squat — Bulgarian Split Squat
- Stance 130% vs 100% of leg length (front toe to bench): knee extension moment 25 vs 39 N·m (−36%), hip extension moment 94 vs 73 N·m (+29%); +10° trunk lean raised the hip moment, knee moment unchanged; rear leg ~190–210 N of ~580–600 N vertical force at the bottom (about a third) — Arakawa 2025, Int J Exerc Sci 18(7):881-894 (Table 1, full text PMC12408075); https://pubmed.ncbi.nlm.nih.gov/40909869/
- Trunk flexion in the BSS increased gluteus maximus, biceps femoris and rectus femoris EMG — Aygun-Polat 2025, BMC Sports Sci Med Rehabil 17:251; https://pubmed.ncbi.nlm.nih.gov/40867012/
- Forward trunk in the lunge raised hip extensor impulse and gluteus maximus / biceps femoris EMG — Farrokhi 2008, J Orthop Sports Phys Ther 38(7):403-409; https://pubmed.ncbi.nlm.nih.gov/18591759/
- Longer split-squat steps raised hip extensor activation with limited effect on the knee extensors; step ≈ leg length suggested — Song 2023, Front Bioeng Biotechnol 11:1277493; https://pubmed.ncbi.nlm.nih.gov/38026855/
- RFESS: gluteus maximus and vastus lateralis EMG similar to split squat and single-leg squat; more biceps femoris than the split squat — Mausehund 2019, J Strength Cond Res 33(7S):S85-S94; https://pubmed.ncbi.nlm.nih.gov/29870422/

### barbell-hip-thrust — Barbell Hip Thrust
- Hip thrust: more upper and lower gluteus maximus and biceps femoris EMG than the back squat; vastus lateralis similar — Contreras 2015, J Appl Biomech 31(6):452-8; https://pubmed.ncbi.nlm.nih.gov/26214739/
- Nine weeks: hip thrusts and squats grew the glutes alike; squats grew the quads and adductors more; higher EMG did not predict more growth — Plotkin 2023, Front Physiol; https://doi.org/10.3389/fphys.2023.1279170
- Feet further forward: less rectus femoris / vasti, more biceps femoris and semitendinosus; gluteus maximus EMG highest at the short (top) position — Krause Neto 2019, J Sports Sci Med 18(2):198-206 (systematic review); https://pmc.ncbi.nlm.nih.gov/articles/PMC6544005/
- Posterior pelvic tilt at the top = hip extension (pelvis on femur), so the finish comes from the hip, not the lumbar spine — anatomy reasoning; no study isolates it.
- Knee at 90° slackens the hamstrings at the knee, so the glutes carry most of the hip extension — anatomy reasoning (consistent with the foot-position data above).

## Core

### ab-crunch-machine — Machine Crunch
- Hip flexors are highly active only in exercises with hip flexion; supported legs raised their activity in hip-flexion sit-ups (why the legs stay passive on the rollers) — Andersson et al. 1997, Eur J Appl Physiol 75:115–123; https://doi.org/10.1007/s004210050135
- Rectus femoris activity was highest in exercises that add hip flexion (bent-knee sit-up, inclined reverse crunch, Power Wheel pike / knee-up) — Escamilla et al. 2006, Phys Ther 86(5):656–671; https://doi.org/10.1093/ptj/86.5.656
- Rectus abdominis runs from the pubis to the lower ribcage: trunk flexion and posterior pelvic tilt; the abdominals are the forced-expiration muscles (exhaling lowers the ribs) — Neumann 2017, Kinesiology of the Musculoskeletal System 3rd ed. (textbook anatomy, not re-checked online)
- Pulling the handles down is shoulder extension (lats, sternal pectoralis) — Neumann 2017 (textbook anatomy)

### side-back-extension — 45° Side Bend
- Quadratus lumborum and deep lateral erector spinae reached their highest activity in ipsilateral trunk flexion in side-lying (intramuscular EMG) — Andersson 1996, Clin Biomech; https://pubmed.ncbi.nlm.nih.gov/11415651/
- Obliques: lateral flexion, rotation and flexion of the spine; EO and IO of one side rotate in opposite directions, so a pure side bend uses both together — ExRx Obliques (https://exrx.net/Muscles/Obliques) and standard anatomy (Neumann 2017).
- Chest turned to the floor makes gravity a flexion moment (back extensors resist), to the ceiling an extension moment (abdominals resist) — mechanics reasoning, not a study.
- Pad too low lets the pelvis tip, so the top hip's abductors join the lift (lateral pelvic tilt on a fixed femur = hip abduction) — anatomy reasoning.
- Obliques are accessory expiratory muscles (exhale on the rise) — standard anatomy, not a study.

### plank — Plank
- Long-lever + posterior-tilt plank raised upper rectus abdominis, lower abdominal and external oblique activity vs the traditional plank; the long lever contributed more; the posterior tilt alone raised only the external oblique (p = 0.028) — Schoenfeld et al. 2014, Sports Biomech 13(3):296–306; https://doi.org/10.1080/14763141.2014.942355
- Posterior pelvic tilt recruits the rectus abdominis and external oblique (more than hollowing) — Drysdale, Earl & Hertel 2004, J Athl Train 39(1):32–36; https://pubmed.ncbi.nlm.nih.gov/15085209/
- Serratus anterior holds the scapula against the thorax and protracts it; gluteus maximus (hip extension) tilts the pelvis posteriorly — Neumann 2017, Kinesiology of the Musculoskeletal System 3rd ed. (textbook anatomy, not re-checked online)

### hanging-leg-raise — Hanging Leg Raise
- Hip flexors highly active only with hip flexion; lifting both legs (not one) required abdominal activation (supine leg lifts) — Andersson et al. 1997, Eur J Appl Physiol 75:115–123; https://doi.org/10.1007/s004210050135
- Hanging knee-up with straps among the most effective exercises for abdominal activation (and for extraneous muscles) — Escamilla et al. 2006, Phys Ther 86(5):656–671; https://doi.org/10.1093/ptj/86.5.656
- The posterior pelvic tilt itself recruits the rectus abdominis and external oblique (more than abdominal hollowing) — Drysdale, Earl & Hertel 2004, J Athl Train 39(1):32–36; https://pubmed.ncbi.nlm.nih.gov/15085209/
- Iliopsoas attaches to the lumbar spine and pelvis and tilts the pelvis forward when it lifts the legs; with the knee straight the hamstrings limit hip flexion to roughly 70–90° — Neumann 2017, Kinesiology of the Musculoskeletal System 3rd ed. (textbook anatomy, not re-checked online)

## Stretching, mobility and drills

Every URL / DOI below was opened and checked against the claim. Items not listed
carry only anatomy (origin / insertion / which joint a muscle crosses) or coaching practice.

### cross-body-shoulder
- Horizontal adduction with the scapula stabilised gained more IR and less posterior shoulder tightness than the same stretch without stabilisation (RCT, 60 volleyball players) — Salamh PA, Kolber MJ, Hanney WJ 2015, Arch Phys Med Rehabil 96(2):349-356; https://nsuworks.nova.edu/hpd_pt_facarticles/128/
- Posterior deltoid is lengthened most by maximal horizontal adduction at 90° flexion; internal rotation adds little (SWE) — J Shoulder Elbow Surg 2022;31(8):1658-1665; https://www.jshoulderelbow.org/article/S1058-2746(22)00261-0/abstract
- Middle posterior capsule: horizontal adduction at 60° elevation (and IR at 30° scapular-plane elevation) are the effective positions (SWE), hence "at or just below shoulder height" — J Shoulder Elbow Surg 2021;30:1186-1195; https://pubmed.ncbi.nlm.nih.gov/32919046/

### sleeper-modified
- Modified sleeper = side-lying, trunk rolled back 20–30°, shoulder 90°, elbow 90°, passive IR with the other hand; meant to reduce shoulder pain at 90° flexion — Wilk KE, Hooks TR, Macrina LC 2013, J Orthop Sports Phys Ther 43(12):891-894; https://doi.org/10.2519/jospt.2013.4990
- In the tennis RCT the therapist held the back "to avoid further trunk rotation" and the hand grasped below the wrist (the basis of the "body does not roll" cue) — Anjupriya D et al. 2023, Sci Rep 13:9124; https://pmc.ncbi.nlm.nih.gov/articles/PMC10241818/

### doorway-pec-low
- Clavicular and sternal parts are stretched by horizontal extension at 90° abduction, the abdominal part at 135°; the clavicular region was also loaded at 45° abduction with trunk rotation and ER (SWE) — Umehara J et al. 2021, J Biomech 121:110416; https://doi.org/10.1016/j.jbiomech.2021.110416
- Basis of "the middle chest needs shoulder height": sternocostal region response depends on abduction angle — Wolfram S, Lipps DB 2023, J Biomech; https://pubmed.ncbi.nlm.nih.gov/37939425 (abstract seen via search only)

### kneeling-lat-bench
- Contralateral trunk rotation, or bending plus rotation, raised lat shear modulus in all its parts with the shoulder elevated (basis of "walk both hands to the other side") — Asayama A et al. 2021, J Biomech 118; https://www.sciencedirect.com/science/article/abs/pii/S0021929021001044

### half-kneeling-hip-flexor
- Half-kneeling hip-extension stretch with an active posterior pelvic tilt (glutes and lower abdominals) reduced reactive hip-flexor force; the conventional version did not (crossover RCT, n = 26) — González-de-la-Flor Á et al. 2024, BMC Musculoskelet Disord 25:853; https://doi.org/10.1186/s12891-024-07988-9
- Hip-extension measures of hip-flexor length are invalid unless pelvic tilt is controlled — PeerJ 2016, article 2325 ("The modified Thomas test is not a valid measure of hip extension unless pelvic tilt is controlled"); https://peerj.com/articles/2325/
- Submaximal (20 % / 60 %) contract-relax contractions gave the same gains as maximal ones (basis of "about a quarter of the strength") — Feland JB, Marin HN 2004, Br J Sports Med 38(4):e18; https://pmc.ncbi.nlm.nih.gov/articles/PMC1724882
- PNF push direction (back knee pulled forward = isometric hip flexion of the stretched leg) follows contract-relax: contract the muscle being stretched — Sharman MJ, Cresswell AG, Riek S 2006, Sports Med; https://pubmed.ncbi.nlm.nih.gov/17052131/

### couch-stretch
- Same pelvic-tilt basis as the half-kneeling stretch (González-de-la-Flor 2024; PeerJ 2016 above); rectus femoris crosses hip and knee (anatomy).

### supine-hamstring
- Stretching with the pelvis in anterior tilt raised hamstring flexibility; with posterior tilt it did not, by either static or PNF method — Sullivan MK, DeJulia JJ, Worrell TW 1992, Med Sci Sports Exerc 24(12); https://www.ovid.com/jnls/acsm-msse/abstract/00005768-199212000-00012~effect-of-pelvic-position-and-stretching-method-on-hamstring
- Ankle dorsiflexion adds strain to the tibial nerve and carries sciatic tension distally during a straight-leg raise (basis of "foot relaxed") — Coppieters MW et al. 2006, J Orthop Res 24(9):1883-1889; https://doi.org/10.1002/jor.20210
- PNF hamstring push = hip extension into the hands (contract-relax); submaximal intensity — Feland & Marin 2004 (above).

### figure-4
- Piriformis lengthening is larger with hip flexion of 115–120°, ER 40–50° and adduction 25–30° than in the usual positions (CT model) — Gulledge BM et al. 2014, Med Eng Phys 36(2):212-218; https://doi.org/10.1016/j.medengphy.2013.10.016
- At 90° hip flexion, 30° adduction lengthened the piriformis more than the figure-4 (45° ER) did (cadaver); basis of "depth comes from the pull, not from pushing the knee out" — McGovern RP, Kivlan BR, Martin RL 2017, Int J Sports Phys Ther 12(7):1068-1077; https://doi.org/10.26603/ijspt20171068

### calf-wall-straight
- 20° of knee flexion removes the gastrocnemius restraint on dorsiflexion (so the straight knee is what targets it) — Baumbach SF et al. 2014, BMC Musculoskelet Disord; https://www.researchgate.net/publication/264164289_The_influence_of_knee_position_on_ankle_dorsiflexion_-_A_biometric_study
- Subtalar position during gastrocnemius stretching did not change dorsiflexion gains; a pronated foot moves more of the motion to the midfoot (so "arch does not roll in" is a neutral-foot cue, not a gains claim) — Johanson MA et al. 2008, J Athl Train 43(2):172-178; https://pmc.ncbi.nlm.nih.gov/articles/PMC2267329/ · follow-up 2014: https://pubmed.ncbi.nlm.nih.gov/25310336/

### calf-wall-bent
- Same as above: from ~20° knee flexion the soleus takes the stretch — Baumbach 2014.

### wrist-extensor
- Maximal ECRB strain with elbow extension, forearm pronation and wrist flexion with ulnar deviation (cadaver) — Takasaki H et al. 2007, J Shoulder Elbow Surg 16(6):854-858; https://doi.org/10.1016/j.jse.2007.03.022

### thread-the-needle
- The lumbar spine rotates little, which is why thoracic-rotation tests lock it (lumbar-locked quadruped position) — Johnson KD et al. 2012, J Athl Train 47(1):52-60; https://www.researchgate.net/publication/223969834_Reliability_of_Thoracic_Spine_Rotation_Range-of-Motion_Measurements_in_Healthy_Adults

### butterfly
- Adductor longus is lengthened by maximal abduction at any hip-flexion angle; the posterior adductor magnus most at 90° flexion (basis of "hinge from the hips") — J Biomech 2020;101:109649 (SWE, 5 hip-flexion angles); https://doi.org/10.1016/j.jbiomech.2020.109649

### band-er-0
- Standing ER at 0° abduction: infraspinatus and teres minor EMG higher with a towel roll than without, not significantly; side-lying ER highest — Reinold MM, Wilk KE, Fleisig GS et al. 2004, J Orthop Sports Phys Ther 34(7):385-394; https://doi.org/10.2519/jospt.2004.34.7.385

### pogo
- Leg stiffness in hopping is adjusted mainly through ankle stiffness — Farley CT, Morgenroth DC 1999, J Biomech 32(3):267-273; https://pubmed.ncbi.nlm.nih.gov/10093026/

### split-step-sprint
- A split step shortened the time to complete a choice-reaction step-and-reach in collegiate tennis players (764 vs 868 ms) — Uzu R, Shinya M, Oda S 2009, J Sports Sci 27(12):1233-1240; https://doi.org/10.1080/02640410903233222

### neck-side
- Neck flexion plus contralateral bending lengthened the upper trapezius and splenius capitis (SWE); the positions adding either rotation were also above rest, and the authors' conclusion names flexion + contralateral bending, so the old "nose toward the armpit" turn is not needed; positions with contralateral bending lengthened the levator scapulae — Yanase K, Ikezoe T, Nakamura M et al. 2021, J Electromyogr Kinesiol; https://www.sciencedirect.com/science/article/abs/pii/S1050641121000560
