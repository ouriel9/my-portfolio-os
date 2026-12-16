package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.text.Bidi;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

/**
 * AC-U8: the Hebrew bidi rules of docs/V3-WORKOUT-UX.md §4.19 over every card, alert, DONE and
 * SAVED string the app builds ({@link WorkoutCopy} with the real res/values(-iw)/workout_session.xml),
 * in both locales, for all 44 exercise names of src/data/exercises.generated.ts and a memo set:
 * B2 (one isolate pair at most, never nested), B3 (no signed number in Hebrew), B5 (plain
 * fractions), B6 (no controls in action labels or the alert), B8 (an ellipsis cut keeps the visual
 * order), B9 (the memo in one FSI…PDI; dropped from the alert when it has a sign or Latin) and B10
 * (no "→" in Hebrew). Plus AC-U7's collapsed hero sizes and D14 (no Hebrew second person).
 */
public class WorkoutBidiTest {

    // ---- the real strings ----------------------------------------------------------------------

    static File res(String dir) {
        for (String base : new String[] { "src/main/res", "app/src/main/res", "android/app/src/main/res", "workout-app/android/app/src/main/res" }) {
            File f = new File(base, dir + "/workout_session.xml");
            if (f.isFile()) return f;
        }
        throw new AssertionError("workout_session.xml not found for " + dir);
    }

    /** res/values(-iw, -fr)/workout_session.xml as Android reads it (escapes, plurals by quantity). */
    static final class XmlStrings implements WorkoutCopy.Strings {
        final Map<String, String> strings = new LinkedHashMap<>();
        final Map<String, Map<String, String>> plurals = new LinkedHashMap<>();
        final boolean hebrew;
        /** 'he' | 'en' | 'fr': picks Android's plural quantity. */
        final String language;

        XmlStrings(File f, boolean hebrew) {
            this(f, hebrew ? "he" : "en");
        }

        XmlStrings(File f, String language) {
            this.language = language;
            this.hebrew = "he".equals(language);
            try {
                Document d = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(f);
                NodeList ss = d.getElementsByTagName("string");
                for (int i = 0; i < ss.getLength(); i++) {
                    Element e = (Element) ss.item(i);
                    strings.put(e.getAttribute("name"), unescape(e.getTextContent()));
                }
                NodeList ps = d.getElementsByTagName("plurals");
                for (int i = 0; i < ps.getLength(); i++) {
                    Element e = (Element) ps.item(i);
                    Map<String, String> q = new HashMap<>();
                    NodeList items = e.getElementsByTagName("item");
                    for (int k = 0; k < items.getLength(); k++) {
                        Element it = (Element) items.item(k);
                        q.put(it.getAttribute("quantity"), unescape(it.getTextContent()));
                    }
                    plurals.put(e.getAttribute("name"), q);
                }
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        }

        static String unescape(String raw) {
            String s = raw.trim();
            StringBuilder b = new StringBuilder();
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                if (c != '\\' || i + 1 >= s.length()) {
                    b.append(c);
                    continue;
                }
                char n = s.charAt(++i);
                if (n == 'u' && i + 4 < s.length()) {
                    b.append((char) Integer.parseInt(s.substring(i + 1, i + 5), 16));
                    i += 4;
                } else if (n == 'n') {
                    b.append('\n');
                } else {
                    b.append(n); // \' \" \\ \@ \?
                }
            }
            return b.toString();
        }

        @Override
        public String get(String key, Object... args) {
            String t = strings.get(key);
            if (t == null) throw new AssertionError("missing string " + key);
            return args.length == 0 ? t : String.format(Locale.ROOT, t, args);
        }

        @Override
        public String plural(String key, int quantity, Object... args) {
            Map<String, String> q = plurals.get(key);
            if (q == null) throw new AssertionError("missing plurals " + key);
            // French: "one" is 0 and 1 (CLDR); Hebrew: one, two, other; English: one, other.
            String which = "fr".equals(language) ? (quantity == 0 || quantity == 1 ? "one" : "other") : quantity == 1 ? "one" : quantity == 2 && hebrew ? "two" : "other";
            String t = q.containsKey(which) ? q.get(which) : q.get("other");
            return String.format(Locale.ROOT, t, args);
        }
    }

    static final XmlStrings EN = new XmlStrings(res("values"), false);
    static final XmlStrings HE = new XmlStrings(res("values-iw"), true);
    /** 3.2.0: French, left to right like English. */
    static final XmlStrings FR = new XmlStrings(res("values-fr"), "fr");

    /** The strings of a plan language ('he' | 'en' | 'fr'). */
    static XmlStrings strings(String locale) {
        return "he".equals(locale) ? HE : "fr".equals(locale) ? FR : EN;
    }

    /** Every plan language: Hebrew (right to left), English and French (left to right). */
    static final String[] LOCALES = { "he", "en", "fr" };

    /**
     * The 44 names (he, en, fr) of src/data/exercises.generated.ts; fr is "" while the generated
     * file has no French yet (the card then shows the English name, WorkoutMirror.Text#get).
     */
    static List<String[]> names() throws Exception {
        File f = null;
        for (String base : new String[] { "../..", "../../workout-app", ".", "workout-app" }) {
            File c = new File(base, "src/data/exercises.generated.ts");
            if (c.isFile()) f = c;
        }
        if (f == null) throw new AssertionError("exercises.generated.ts not found");
        String s = new String(Files.readAllBytes(f.toPath()), StandardCharsets.UTF_8);
        Matcher m = Pattern.compile("\"name\": \\{\\s*\"he\": \"([^\"]*)\",\\s*\"en\": \"([^\"]*)\"(?:,\\s*\"fr\": \"([^\"]*)\")?").matcher(s);
        List<String[]> out = new ArrayList<>();
        while (m.find()) out.add(new String[] { m.group(1), m.group(2), m.group(3) != null ? m.group(3) : "" });
        return out;
    }

    static final String[] MEMOS = { "", "מושב 3 · אחיזה רחבה", "שיפוע −15°", "Seat 4 · wide grip", "גובה פולי 14 · מושב 3", "45° · EZ" };

    // ---- the scenarios -------------------------------------------------------------------------

    static final long T0 = WorkoutMirrorTest.T0;

    static WorkoutMirror.Step named(String id, int ex, int setIndex, String[] name, int setNo, int setCount, String kind, Double kg, Integer reps, int rest, String memo) {
        WorkoutMirror.Step s = WorkoutMirrorTest.step(id, ex, setIndex, name[1], setNo, setCount, kind, kg, reps, rest);
        s.exercise = new WorkoutMirror.Text(name[0], name[1], name.length > 2 ? name[2] : "");
        s.memo = memo;
        s.targetReps = reps != null ? reps + 2 : null;
        s.incrementKg = kg != null ? 2.5 : null;
        return s;
    }

    /** A plan over two names: warm-up + 2 sets (one at 82.5, one bodyweight with assistance), then a hold. */
    static WorkoutMirror.Plan plan(String locale, String[] a, String[] b, String memo) {
        WorkoutMirror.Step hold = named("h1", 1, 1, b, 2, 2, "normal", null, null, 60, memo);
        hold.durationSec = 45;
        WorkoutMirror.Plan p = WorkoutMirrorTest.plan(
            2,
            named("w1", 0, 0, a, 1, 1, "warmup", 40.0, 8, 90, memo),
            named("a1", 0, 1, a, 1, 2, "normal", 82.5, 8, 120, memo),
            named("a2", 0, 2, a, 2, 2, "normal", 82.5, 8, 120, memo),
            named("b1", 1, 0, b, 1, 2, "normal", -10.0, 12, 0, memo),
            hold
        );
        p.locale = locale;
        p.weekNo = 3;
        return p;
    }

    static void press(WorkoutMirror m, String c, Double v, String id, Double r, long at) {
        m.press(c, v, id, r, null, false, at, WorkoutMirror.SRC_NOTIFICATION);
    }

    /** Every string of every surface along the walk, tagged with what it is. */
    static List<String[]> walk(String locale, String[] a, String[] b, String memo) {
        XmlStrings s = strings(locale);
        WorkoutCopy copy = new WorkoutCopy(s, locale);
        WorkoutMirror.Plan p = plan(locale, a, b, memo);
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        List<String[]> out = new ArrayList<>();
        long t = T0;
        collect(out, copy, m, t + 1_000L); // GO · intro (warm-up)
        press(m, WorkoutMirror.C_LOG, null, "w1", null, t += 60_000L);
        collect(out, copy, m, t + 1_000L); // REST, just logged (3.0.1: no undo window)
        collect(out, copy, m, t + 30_000L); // REST
        collect(out, copy, m, t + 200_000L); // GO · late
        press(m, WorkoutMirror.C_LOG, null, "a1", 7.0, t += 200_000L);
        press(m, WorkoutMirror.C_NEXT, null, "a2", 6.0, t + 5_000L);
        collect(out, copy, m, t + 20_000L); // REST, the GO target changed
        press(m, WorkoutMirror.C_START, null, null, null, t += 130_000L);
        collect(out, copy, m, t + 10_000L); // in set (GO · started)
        press(m, WorkoutMirror.C_LOG, null, "a2", null, t += 40_000L);
        collect(out, copy, m, t + 3_000L); // REST · next exercise
        collect(out, copy, m, t + 200_000L); // GO · intro, the next exercise
        press(m, WorkoutMirror.C_LOG, null, "b1", null, t += 200_000L);
        collect(out, copy, m, t + 3_000L); // GO · superset-like 0 s transition into the hold
        press(m, WorkoutMirror.C_LOG, null, "h1", null, t += 10_000L);
        collect(out, copy, m, t + 5_000L); // WORKING (hold)
        press(m, WorkoutMirror.C_LOG, null, "h1", null, t += 50_000L);
        collect(out, copy, m, t + 5_000L); // DONE
        return out;
    }

    static void collect(List<String[]> out, WorkoutCopy copy, WorkoutMirror m, long now) {
        WorkoutLiveView v = WorkoutLiveView.of(m, now);
        if (v.done()) {
            out.add(new String[] { "title", copy.doneTitle(v.plan, v.snap) });
            out.add(new String[] { "text", copy.doneText(v.plan, v.snap, now) });
            out.add(new String[] { "big", copy.doneBig(v.plan, v.snap, now) });
            for (WorkoutCopy.Action a : copy.doneActions(v.plan, v.snap, true, "h1")) out.add(new String[] { "action", a.label });
            out.add(new String[] { "title", copy.savedTitle(v.snap) });
            out.add(new String[] { "text", copy.savedText() });
            return;
        }
        for (boolean live : new boolean[] { false, true }) {
            for (boolean norec : new boolean[] { false, true }) {
                copy.heartRate = live ? 128 : null; // Garmin 2b: "♥ 128 · " on the LIVE variants
                WorkoutCopy.Card c = copy.card(v, live, norec);
                out.add(new String[] { "title", c.title });
                out.add(new String[] { "text", c.text });
                out.add(new String[] { "title", c.cTitle });
                out.add(new String[] { "text", c.cText });
                out.add(new String[] { "sub", c.sub });
                out.add(new String[] { "hero", c.heroText });
                if (c.chip != null) out.add(new String[] { "chip", c.chip });
                if (c.pill != null) out.add(new String[] { "action", c.pill.label });
                for (WorkoutCopy.Action a : c.actions) out.add(new String[] { "action", a.label });
            }
        }
        if (v.goState() && v.restPhase()) {
            out.add(new String[] { "alert", copy.alertTitle(v) });
            out.add(new String[] { "alert", copy.alertText(v) });
            out.add(new String[] { "alert", copy.alertAction() });
        }
    }

    @Test
    public void theDoneCardIsTheBigButtonCard() throws Exception {
        for (String locale : LOCALES) {
            XmlStrings s = strings(locale);
            WorkoutCopy copy = new WorkoutCopy(s, locale);
            WorkoutMirror m = WorkoutMirrorTest.started(plan(locale, names().get(0), names().get(1), ""));
            long t = T0;
            for (String id : new String[] { "w1", "a1", "a2", "b1", "h1" }) press(m, WorkoutMirror.C_LOG, null, id, null, t += 200_000L);
            press(m, WorkoutMirror.C_LOG, null, "h1", null, t += 50_000L); // the hold ends: DONE
            WorkoutLiveView v = WorkoutLiveView.of(m, t + 5_000L);
            assertTrue(v.done());
            WorkoutCopy.Card c = copy.doneCard(v);
            assertTrue("the check is the hero", c.heroCheck);
            assertNull(c.heroChronoAt);
            assertEquals("", c.heroText);
            assertEquals(WorkoutCopy.TONE_DONE, c.tone);
            assertEquals(copy.doneTitle(v.plan, v.snap), c.title);
            assertEquals(c.title, c.cTitle);
            assertEquals(copy.doneText(v.plan, v.snap, v.now), c.text);
            assertEquals(c.text, c.cText);
            // [שמירה] is the primary button and the pill; "undo last set" while a native undo exists
            assertEquals(2, c.actions.size());
            assertEquals(WorkoutCopy.K_SAVE, c.actions.get(0).kind);
            assertEquals(WorkoutCopy.REQ_DONE_SAVE, c.actions.get(0).req);
            assertEquals(s.get("ws_action_save"), c.actions.get(0).label);
            assertEquals(WorkoutCopy.K_UNDO_LAST, c.actions.get(1).kind);
            assertEquals(s.get("ws_action_undo_last"), c.actions.get(1).label);
            assertEquals(c.actions.get(0), c.pill);
            // no undo left: Save alone
            WorkoutMirror.Snapshot snap = WorkoutMirrorTest.ready(v.plan, 0, 0, T0);
            snap.phase = WorkoutMirror.DONE;
            WorkoutMirror bare = new WorkoutMirror();
            assertTrue(bare.start(v.plan, snap));
            WorkoutCopy.Card one = copy.doneCard(WorkoutLiveView.of(bare, T0 + 1_000L));
            assertEquals(1, one.actions.size());
            assertEquals(WorkoutCopy.K_SAVE, one.pill.kind);
        }
    }

    @Test
    public void theSubtextCarriesTheLiveHeartRate() {
        for (String locale : LOCALES) {
            WorkoutCopy copy = new WorkoutCopy(strings(locale), locale);
            WorkoutMirror m = WorkoutMirrorTest.started(WorkoutMirrorTest.benchCurl());
            WorkoutLiveView v = WorkoutLiveView.of(m, T0 + 1_000L);
            String plain = copy.card(v, false, false).sub;
            copy.heartRate = 128;
            assertEquals("♥ 128 · " + plain, copy.card(v, false, false).sub);
            assertTrue(copy.card(v, false, true).sub.endsWith("♥ 128 · " + plain)); // after "watch not recording"
            copy.heartRate = 0; // no reading
            assertEquals(plain, copy.card(v, false, false).sub);
        }
    }

    /**
     * 3.2.0: a French plan gives a French card, left to right, with JS's French labels ("82,5 kg"),
     * the card's own weights with a decimal comma, and the English name where JS sent no French one.
     */
    @Test
    public void aFrenchPlanSpeaksFrench() {
        String[] bench = { "לחיצת חזה במוט על ספסל שטוח", "Barbell Bench Press", "Développé couché à la barre" };
        String[] plank = { "פלאנק", "Plank" }; // an older JS build: no French name
        String nb = String.valueOf(WorkoutBidi.NBSP);
        WorkoutCopy copy = new WorkoutCopy(FR, "fr");
        assertFalse("French reads left to right", copy.rtl());
        WorkoutMirror.Plan p = plan("fr", bench, plank, "");
        for (WorkoutMirror.Step st : p.steps) {
            if (st.weightKg != null) st.weightLabel = new WorkoutMirror.Text(st.weightLabel.he, st.weightLabel.en, st.weightLabel.en.replace('.', ','));
        }
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        long t = T0;

        // GO · intro (the warm-up): the weight steps are the card's own numbers, with a comma
        WorkoutCopy.Card c = copy.card(WorkoutLiveView.of(m, t + 1_000L), false, false);
        assertEquals("Maintenant" + nb + ": " + bench[2], c.title);
        assertEquals("40" + nb + "kg × 8 · série 1/1", c.text);
        assertEquals("40×8", c.heroText);
        assertEquals("▶ Commencer la série 1", c.actions.get(0).label);
        assertEquals("37,5" + nb + "kg", c.actions.get(1).label);
        assertEquals("42,5" + nb + "kg", c.actions.get(2).label);
        assertEquals("▶ Série 1", c.pill.label);

        // REST after it: JS's label, the reps in French, the buttons
        press(m, WorkoutMirror.C_LOG, null, "w1", null, t += 60_000L);
        c = copy.card(WorkoutLiveView.of(m, t + 30_000L), false, false);
        assertEquals("Suivant" + nb + ": série 1/2 · 82,5" + nb + "kg × 8", c.title);
        assertEquals("8" + nb + "rép. enregistrées · " + bench[2], c.text);
        assertEquals("+30" + nb + "s", c.actions.get(1).label);
        assertEquals("Série 1" + nb + ": 7", c.actions.get(2).label);

        // GO · late: the overtime hero, the compact load with a comma, the alert
        WorkoutLiveView late = WorkoutLiveView.of(m, t + 200_000L);
        c = copy.card(late, false, false);
        assertEquals("Maintenant" + nb + ": série 1/2 · 82,5" + nb + "kg × 8", c.title);
        assertEquals("Repos terminé · " + bench[2], c.text);
        assertEquals("82,5×8", c.heroText);
        assertEquals("Série 1/2 maintenant", c.cTitle);
        assertEquals("Série 1", c.chip);
        assertEquals("Maintenant" + nb + ": série 1/2 · 82,5" + nb + "kg × 8", copy.alertTitle(late));
        assertEquals("Repos terminé · " + bench[2], copy.alertText(late));
        assertEquals("+30" + nb + "s", copy.alertAction());

        // the next exercise has no French name: its English one
        press(m, WorkoutMirror.C_LOG, null, "a1", null, t += 200_000L);
        press(m, WorkoutMirror.C_LOG, null, "a2", null, t += 200_000L);
        c = copy.card(WorkoutLiveView.of(m, t + 3_000L), false, false);
        assertEquals("Suivant" + nb + ": Plank", c.title);

        // DONE's week line: "3e séance de la semaine · 58 min"
        String done = copy.doneText(p, m.state(), t);
        assertTrue(done, done.startsWith("3e séance de la semaine · ") && done.endsWith(nb + "min"));

        // the music controls (WorkoutMedia) in the watch's language
        WorkoutMirror.Step warmup = p.steps.get(0);
        WorkoutMirror.Step set = p.steps.get(1);
        assertEquals("Échauffement 1/1", WorkoutCopy.mediaSetLabel(warmup, "fr"));
        assertEquals("Série 1/2", WorkoutCopy.mediaSetLabel(set, "fr"));
        assertEquals("Set 1/2", WorkoutCopy.mediaSetLabel(set, "en"));
        assertEquals("סט 1/2", WorkoutCopy.mediaSetLabel(set, "he"));
        assertEquals("Toutes les séries enregistrées", WorkoutCopy.mediaAllLogged("fr"));
        assertEquals("All sets logged", WorkoutCopy.mediaAllLogged("en"));
        assertEquals("כל הסטים נרשמו", WorkoutCopy.mediaAllLogged("he"));
        // Hebrew and English keep the decimal point
        assertEquals("82,5", WorkoutCopy.decimal("82.5", "fr"));
        assertEquals("82.5", WorkoutCopy.decimal("82.5", "en"));
        assertEquals("82.5", WorkoutCopy.decimal("82.5", "he"));
    }

    // ---- the rules -----------------------------------------------------------------------------

    @Test
    public void everyStringOfEverySurfaceKeepsTheBidiRules() throws Exception {
        List<String[]> names = names();
        assertEquals(44, names.size());
        List<String> failures = new ArrayList<>();
        int checked = 0;
        for (String locale : LOCALES) {
            boolean he = "he".equals(locale);
            for (int i = 0; i < names.size(); i++) {
                String memo = MEMOS[i % MEMOS.length];
                for (String[] e : walk(locale, names.get(i), names.get((i + 7) % names.size()), memo)) {
                    String kind = e[0];
                    String s = e[1];
                    if (s == null || s.isEmpty()) continue;
                    checked++;
                    String where = locale + " " + kind + " [" + names.get(i)[1] + " / memo '" + memo + "']: " + visible(s);
                    int pairs = WorkoutBidi.isolatePairs(s);
                    if (pairs < 0 || pairs > 1) failures.add("B2 " + where);
                    if (he && WorkoutBidi.hasSignedNumber(s)) failures.add("B3 " + where);
                    if (WorkoutBidi.hasSpacedFraction(s)) failures.add("B5 " + where);
                    if (("action".equals(kind) || "alert".equals(kind)) && WorkoutBidi.hasControl(s)) failures.add("B6 " + where);
                    if (he && WorkoutBidi.hasRightArrow(s)) failures.add("B10 " + where);
                    if ("alert".equals(kind) && !memo.isEmpty() && WorkoutBidi.hasSignOrLatin(memo) && s.contains(memo)) failures.add("B9 alert " + where);
                    if (("title".equals(kind) || "text".equals(kind)) && !ellipsisSafe(s, he)) failures.add("B8 " + where);
                    if (he && (s.contains("אתה") || s.contains("שלך") || s.matches(".*(^|\\s)לך(\\s|$).*"))) failures.add("D14 " + where);
                }
            }
        }
        assertTrue(checked > 7_500);
        Map<String, Integer> byRule = new java.util.TreeMap<>();
        for (String f : failures) byRule.merge(f.substring(0, f.indexOf(' ')), 1, Integer::sum);
        List<String> distinct = new ArrayList<>(new java.util.LinkedHashSet<>(failures));
        assertTrue(failures.size() + " failures " + byRule + ", first:\n" + String.join("\n", distinct.subList(0, Math.min(40, distinct.size()))), failures.isEmpty());
    }

    @Test
    public void theMemoSitsInOneFirstStrongIsolateInCardText() {
        String[] bench = { "לחיצת חזה במוט על ספסל שטוח", "Barbell Bench Press", "Développé couché à la barre" };
        for (String locale : LOCALES) {
            for (String[] e : walk(locale, bench, bench, "שיפוע −15°")) {
                String s = e[1];
                if (s == null || !s.contains("שיפוע")) continue;
                if ("alert".equals(e[0])) throw new AssertionError("a memo with a sign reached the alert: " + visible(s));
                int at = s.indexOf("שיפוע");
                assertTrue(visible(s), at > 0 && s.charAt(at - 1) == WorkoutBidi.FSI);
                assertTrue(visible(s), s.indexOf(WorkoutBidi.PDI, at) > at);
            }
        }
        // a plain Hebrew memo goes into the alert plainly (B9)
        assertEquals("גובה פולי 14", WorkoutBidi.memoForAlert("גובה פולי 14"));
        assertEquals("", WorkoutBidi.memoForAlert("Seat 4"));
        assertEquals("", WorkoutBidi.memoForAlert("שיפוע −15°"));
    }

    /**
     * B8: cut at every length from 8 to 40 (Android's end ellipsis keeps the logical start); the
     * kept letters, digits and signs must appear in the same visual order as in the whole string
     * (the E6 class: a sign or a number jumping to the other side). A cut right after a separator
     * ("1/" of "1/4", "82." of "82.5") only moves that separator, as any cut fraction does, and is
     * not counted.
     */
    static boolean ellipsisSafe(String s, boolean rtl) {
        int[] full = visualOrder(s, rtl);
        for (int n = 8; n <= Math.min(40, s.length() - 1); n++) {
            if (Character.isLowSurrogate(s.charAt(n))) continue;
            if (!Character.isLetterOrDigit(s.charAt(n - 1))) continue;
            int[] cut = visualOrder(s.substring(0, n) + "…", rtl);
            List<Integer> a = new ArrayList<>();
            for (int i : full) if (i < n && shown(s.charAt(i))) a.add(i);
            List<Integer> b = new ArrayList<>();
            for (int i : cut) if (i < n && shown(s.charAt(i))) b.add(i);
            if (!a.equals(b)) return false;
        }
        return true;
    }

    private static boolean shown(char c) {
        return Character.isLetterOrDigit(c) || c == '+' || c == '-' || c == '\u2212';
    }

    /** Logical indices in visual (left-to-right) order. */
    static int[] visualOrder(String s, boolean rtl) {
        Bidi b = new Bidi(s, rtl ? Bidi.DIRECTION_RIGHT_TO_LEFT : Bidi.DIRECTION_LEFT_TO_RIGHT);
        int n = s.length();
        byte[] levels = new byte[n];
        Integer[] idx = new Integer[n];
        for (int i = 0; i < n; i++) {
            levels[i] = (byte) b.getLevelAt(i);
            idx[i] = i;
        }
        Bidi.reorderVisually(levels, 0, idx, 0, n);
        int[] out = new int[n];
        for (int i = 0; i < n; i++) out[i] = idx[i];
        return out;
    }

    static String visible(String s) {
        StringBuilder b = new StringBuilder();
        for (char c : s.toCharArray()) {
            if (WorkoutBidi.isControl(c)) b.append(String.format(Locale.ROOT, "<%04X>", (int) c));
            else if (c == WorkoutBidi.NBSP) b.append('_');
            else b.append(c);
        }
        return b.toString();
    }

    @Test
    public void theRulesCatchTheirOwnViolations() {
        String lri = String.valueOf(WorkoutBidi.LRI);
        String fsi = String.valueOf(WorkoutBidi.FSI);
        String pdi = String.valueOf(WorkoutBidi.PDI);
        assertEquals(-1, WorkoutBidi.isolatePairs(fsi + "a" + lri + "+5" + pdi + pdi)); // E6: nested
        assertEquals(2, WorkoutBidi.isolatePairs(lri + "1" + pdi + lri + "2" + pdi));
        assertEquals(1, WorkoutBidi.isolatePairs("סט 2 · " + fsi + "שיפוע −15°" + pdi));
        assertTrue(WorkoutBidi.hasSignedNumber("עוד +30 שנ׳"));
        assertTrue(WorkoutBidi.hasSignedNumber("−10 ק״ג"));
        assertFalse(WorkoutBidi.hasSignedNumber("סט 2 · " + fsi + "שיפוע −15°" + pdi)); // inside the memo's isolate
        assertFalse(WorkoutBidi.hasSignedNumber("A-1"));
        assertTrue(WorkoutBidi.hasSpacedFraction("3 / 4"));
        assertFalse(WorkoutBidi.hasSpacedFraction("3/4"));
        assertTrue(WorkoutBidi.hasRightArrow("142 → 118"));
        assertFalse(WorkoutBidi.hasRightArrow("142 ← 118"));
        assertTrue(WorkoutBidi.hasControl("עוד" + lri));
        assertEquals("80 ק״ג", WorkoutBidi.strip(lri + "80 ק״ג" + pdi));
        assertTrue(ellipsisSafe("הבא: סט 3 · 80 ק״ג × 8 · לחיצת חזה במוט על ספסל שטוח", true));
        assertTrue(ellipsisSafe("Next: set 3 · 80 kg × 8 · Barbell Bench Press", false));
    }

    // ---- AC-U7 and the string sets -------------------------------------------------------------

    @Test
    public void collapsedAndExpandedHeroSizesFollowTheGlyphCount() {
        // owner directive (9 Dec 2026): the collapsed hero is 28 dp (it wins over AC-U7's 26)
        assertEquals(28, WorkoutCopy.collapsedHeroDp("1:23"));
        assertEquals(22, WorkoutCopy.collapsedHeroDp("80×800"));
        assertEquals(22, WorkoutCopy.collapsedHeroDp("12:34:"));
        assertEquals(18, WorkoutCopy.collapsedHeroDp("102.5×12"));
        assertEquals(56, WorkoutCopy.expandedHeroDp("1:23"));
        assertTrue(WorkoutCopy.expandedHeroDp("102.5×12") < 56);
        assertTrue(WorkoutCopy.expandedHeroDp("102.5×12") >= 32);
    }

    @Test
    public void bothLocalesHaveTheSameKeys() {
        assertEquals(EN.strings.keySet(), HE.strings.keySet());
        assertEquals(EN.plurals.keySet(), HE.plurals.keySet());
        for (String k : Arrays.asList("ws_action_log_fewer", "ws_text_logged")) {
            assertTrue(k, HE.plurals.get(k).containsKey("two"));
        }
        // 3.2.0: French has every key too, and every plural has "one" (0 and 1) and "other"
        assertEquals(EN.strings.keySet(), FR.strings.keySet());
        assertEquals(EN.plurals.keySet(), FR.plurals.keySet());
        for (Map.Entry<String, Map<String, String>> e : FR.plurals.entrySet()) {
            assertTrue(e.getKey(), e.getValue().containsKey("one") && e.getValue().containsKey("other"));
        }
        // the Health Connect privacy screen too
        XmlStrings hcEn = new XmlStrings(new File(res("values").getParentFile(), "health_connect.xml"), "en");
        XmlStrings hcFr = new XmlStrings(new File(res("values-fr").getParentFile(), "health_connect.xml"), "fr");
        assertEquals(hcEn.strings.keySet(), hcFr.strings.keySet());
        for (String v : hcFr.strings.values()) assertFalse(v, v.contains("'") || v.trim().isEmpty());
    }

    /** The format arguments of a string ("%1$s", "%2$d"), as a sorted set. */
    static java.util.Set<String> formatArgs(String s) {
        java.util.Set<String> out = new java.util.TreeSet<>();
        Matcher m = Pattern.compile("%\\d\\$[sd]").matcher(s);
        while (m.find()) out.add(m.group());
        return out;
    }

    /**
     * 3.2.0 French (the glossary of lane L1): the same format arguments as the English (a plural's
     * "one" may use the number the English "one" spells, since French "one" is 0 and 1), no bidi
     * control, the typographic apostrophe, a no-break space before ":" and a narrow one before "?",
     * "!" and ";", and a no-break space between a number and its unit.
     */
    @Test
    public void frenchStringsKeepTheEnglishArgumentsAndTheFrenchTypography() {
        List<String> failures = new ArrayList<>();
        Map<String, String> all = new LinkedHashMap<>(FR.strings);
        for (Map.Entry<String, Map<String, String>> e : FR.plurals.entrySet()) {
            java.util.Set<String> en = formatArgs(EN.plurals.get(e.getKey()).get("other"));
            for (Map.Entry<String, String> q : e.getValue().entrySet()) {
                all.put(e.getKey() + "#" + q.getKey(), q.getValue());
                if (!formatArgs(q.getValue()).equals(en)) failures.add("args " + e.getKey() + "#" + q.getKey() + " " + formatArgs(q.getValue()) + " vs " + en);
            }
        }
        for (Map.Entry<String, String> e : FR.strings.entrySet()) {
            if (!formatArgs(e.getValue()).equals(formatArgs(EN.strings.get(e.getKey())))) failures.add("args " + e.getKey());
        }
        Pattern unit = Pattern.compile("(\\d|%\\d\\$[sd]) (kg|lb|s|min|h|rép\\.)(?!\\p{L})");
        for (Map.Entry<String, String> e : all.entrySet()) {
            String k = e.getKey();
            String v = e.getValue();
            if (WorkoutBidi.hasControl(v)) failures.add("control " + k);
            if (v.contains("'") || v.contains("\"")) failures.add("straight quote " + k + ": " + v);
            for (int i = 0; i < v.length(); i++) {
                char c = v.charAt(i);
                if (c == ':' && (i == 0 || v.charAt(i - 1) != WorkoutBidi.NBSP)) failures.add("':' without a no-break space " + k + ": " + visible(v));
                if ((c == '?' || c == '!' || c == ';') && (i == 0 || v.charAt(i - 1) != '\u202F')) failures.add("'" + c + "' without a narrow no-break space " + k);
            }
            if (unit.matcher(v).find()) failures.add("number and unit apart " + k + ": " + visible(v));
            if (v.contains("→")) failures.add("arrow " + k);
        }
        assertTrue(failures.size() + " failures:\n" + String.join("\n", failures), failures.isEmpty());
        // the plural rule: 0 and 1 are singular in French
        assertEquals("0\u00A0rép. enregistrée · x", FR.plural("ws_text_logged", 0, 0, "x"));
        assertEquals("1\u00A0rép. enregistrée · x", FR.plural("ws_text_logged", 1, 1, "x"));
        assertEquals("2\u00A0rép. enregistrées · x", FR.plural("ws_text_logged", 2, 2, "x"));
    }
}
