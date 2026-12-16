package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.Test;

/**
 * What the CLASSIC expanded custom view shows, as against the card's strings (V3-WORKOUT-UX §4.4,
 * §4.19, owner directive 1; the visual slips of pipeline run 48377454917):
 * <ul>
 *   <li>the title in two lines broken at its first " · ", so no line ends with the separator
 *       ("· 3/4 הבא: סט" was a wrap after the dot, drawn at the line's left end in Hebrew);</li>
 *   <li>the text line without a trailing name the card's exercise already is ("נרשמו 8 חזרות · ל…");</li>
 *   <li>the hero yields width only where the title's first line would not fit (360 dp: "סט …/2").</li>
 * </ul>
 */
public class WorkoutViewTextTest {

    static final long T0 = WorkoutMirrorTest.T0;

    /** The cards of WorkoutBidiTest's walk (every state of the card), CLASSIC wording. */
    static List<WorkoutCopy.Card> cards(String locale, String[] a, String[] b, String memo) {
        WorkoutCopy copy = new WorkoutCopy(WorkoutBidiTest.strings(locale), locale);
        WorkoutMirror m = WorkoutMirrorTest.started(WorkoutBidiTest.plan(locale, a, b, memo));
        List<WorkoutCopy.Card> out = new ArrayList<>();
        long t = T0;
        add(out, copy, m, t + 1_000L); // GO · intro (warm-up)
        WorkoutBidiTest.press(m, WorkoutMirror.C_LOG, null, "w1", null, t += 60_000L);
        add(out, copy, m, t + 1_000L); // REST, undo window
        add(out, copy, m, t + 30_000L); // REST
        add(out, copy, m, t + 200_000L); // GO · late
        WorkoutBidiTest.press(m, WorkoutMirror.C_LOG, null, "a1", 7.0, t += 200_000L);
        WorkoutBidiTest.press(m, WorkoutMirror.C_NEXT, null, "a2", 6.0, t + 5_000L);
        add(out, copy, m, t + 20_000L); // REST, the GO target changed
        WorkoutBidiTest.press(m, WorkoutMirror.C_START, null, null, null, t += 130_000L);
        add(out, copy, m, t + 10_000L); // GO · started
        WorkoutBidiTest.press(m, WorkoutMirror.C_LOG, null, "a2", null, t += 40_000L);
        add(out, copy, m, t + 3_000L); // REST · next exercise
        add(out, copy, m, t + 200_000L); // GO · intro, the next exercise
        WorkoutBidiTest.press(m, WorkoutMirror.C_LOG, null, "b1", null, t += 200_000L);
        add(out, copy, m, t + 3_000L);
        WorkoutBidiTest.press(m, WorkoutMirror.C_LOG, null, "h1", null, t += 10_000L);
        add(out, copy, m, t + 5_000L); // WORKING (hold)
        WorkoutBidiTest.press(m, WorkoutMirror.C_LOG, null, "h1", null, t += 50_000L);
        add(out, copy, m, t + 5_000L); // DONE
        return out;
    }

    static void add(List<WorkoutCopy.Card> out, WorkoutCopy copy, WorkoutMirror m, long now) {
        WorkoutLiveView v = WorkoutLiveView.of(m, now);
        out.add(v.done() ? copy.doneCard(v) : copy.card(v, false, false));
    }

    static String line(WorkoutCopy.Card c) {
        return c.textChronoFrom != null ? c.textAfter : c.text;
    }

    // ---- the title -----------------------------------------------------------------------------

    @Test
    public void theRestTitleBreaksBeforeTheLoad() {
        assertEquals("הבא: סט 3/4\n80 ק״ג × 8", WorkoutCopy.viewTitle("הבא: סט 3/4 · 80 ק״ג × 8"));
        assertEquals("Next: set 3/4\n80 kg × 8", WorkoutCopy.viewTitle("Next: set 3/4 · 80 kg × 8"));
        assertEquals("only the first separator", "האימון הושלם\n13 סטים · שיא חדש", WorkoutCopy.viewTitle("האימון הושלם · 13 סטים · שיא חדש"));
        assertEquals("no separator: as is", "הבא: פרפר הפוך בפולי", WorkoutCopy.viewTitle("הבא: פרפר הפוך בפולי"));
        String fsi = String.valueOf(WorkoutBidi.FSI);
        String pdi = String.valueOf(WorkoutBidi.PDI);
        assertEquals("never inside an isolate", fsi + "a · b" + pdi + "\nc", WorkoutCopy.viewTitle(fsi + "a · b" + pdi + " · c"));
        assertEquals("a separator at the end stays", "x · ", WorkoutCopy.viewTitle("x · "));
        assertEquals("", WorkoutCopy.viewTitle(null));
    }

    @Test
    public void everyExpandedTitleIsOneOrTwoCleanLines() throws Exception {
        List<String[]> names = WorkoutBidiTest.names();
        int checked = 0;
        for (String locale : WorkoutBidiTest.LOCALES) {
            for (int i = 0; i < names.size(); i++) {
                String memo = WorkoutBidiTest.MEMOS[i % WorkoutBidiTest.MEMOS.length];
                for (WorkoutCopy.Card c : cards(locale, names.get(i), names.get((i + 7) % names.size()), memo)) {
                    String v = WorkoutCopy.viewTitle(c.title);
                    String[] lines = v.split("\n", -1);
                    assertTrue(v, lines.length <= 2);
                    for (String l : lines) {
                        assertEquals("no space at a line's ends: " + v, l.trim(), l);
                        assertTrue("no line starts or ends with the separator: " + v, !l.startsWith("·") && !l.endsWith("·"));
                    }
                    assertEquals("only the separator became the break", c.title, v.replace("\n", WorkoutCopy.SEP));
                    checked++;
                }
            }
        }
        assertTrue("every card of every name in every locale (" + checked + ")", checked >= 3 * 44 * 11);
    }

    // ---- the text line -------------------------------------------------------------------------

    @Test
    public void theTextLineKeepsTheFactAndDropsOnlyTheNameTheCardAlreadyIs() throws Exception {
        List<String[]> names = WorkoutBidiTest.names();
        int dropped = 0;
        for (String locale : WorkoutBidiTest.LOCALES) {
            for (int i = 0; i < names.size(); i++) {
                String memo = WorkoutBidiTest.MEMOS[i % WorkoutBidiTest.MEMOS.length];
                for (WorkoutCopy.Card c : cards(locale, names.get(i), names.get((i + 7) % names.size()), memo)) {
                    String text = line(c);
                    String v = WorkoutCopy.viewText(text, c.trailingName);
                    assertTrue(text + " -> " + v, text.startsWith(v));
                    assertEquals("an empty text stays empty, a text never becomes empty", text.isEmpty(), v.isEmpty());
                    assertTrue("no dangling separator: " + v, !v.endsWith("·") && v.trim().equals(v));
                    if (!v.equals(text)) {
                        assertEquals("only \" · {exercise}\" goes", text, v + WorkoutCopy.SEP + c.trailingName);
                        dropped++;
                    }
                }
            }
        }
        assertTrue("the REST and GO lines of the same exercise lose the name", dropped > 100);
    }

    @Test
    public void restAndGoShowTheFactWhole() throws Exception {
        String[] bench = { "לחיצת חזה במוט על ספסל שטוח", "Barbell Bench Press" };
        String[] fly = { "פרפר הפוך בפולי", "Cable Reverse Fly" };
        List<WorkoutCopy.Card> he = cards("he", bench, fly, "");
        // 1: REST in the undo window after the warm-up (8 reps); 3: GO · late
        assertEquals("נרשמו 8 חזרות · " + bench[0], he.get(1).text);
        assertEquals("נרשמו 8 חזרות", WorkoutCopy.viewText(he.get(1).text, he.get(1).trailingName));
        // 3.2.0 (D63): the hero counts the overtime ("+00:26"), so the line says what happened
        assertEquals("המנוחה נגמרה", WorkoutCopy.viewText(line(he.get(3)), he.get(3).trailingName));
        assertEquals(WorkoutCopy.OVER_FORMAT, he.get(3).heroFormat);
        List<WorkoutCopy.Card> en = cards("en", bench, fly, "");
        assertEquals("8 reps logged", WorkoutCopy.viewText(en.get(1).text, en.get(1).trailingName));
        // 3.2.0: French (a name JS sent in French, or the English one from an older JS build)
        String[] benchFr = { bench[0], bench[1], "Développé couché à la barre" };
        List<WorkoutCopy.Card> fr = cards("fr", benchFr, fly, "");
        assertEquals("8\u00A0rép. enregistrées · " + benchFr[2], fr.get(1).text);
        assertEquals("8\u00A0rép. enregistrées", WorkoutCopy.viewText(fr.get(1).text, fr.get(1).trailingName));
        assertEquals("Repos terminé", WorkoutCopy.viewText(line(fr.get(3)), fr.get(3).trailingName));
        assertEquals("Suivant\u00A0: série 1/2\n82.5\u00A0kg × 8", WorkoutCopy.viewTitle(fr.get(1).title));
        assertEquals(fr.get(6).text, WorkoutCopy.viewText(fr.get(6).text, fr.get(6).trailingName));
        assertEquals("Suivant\u00A0: " + fly[1], fr.get(6).title);
        // REST · next exercise (6) and the next exercise's GO · intro (7) keep their text: the name there is news
        for (int k : new int[] { 6, 7 }) assertEquals(he.get(k).text, WorkoutCopy.viewText(he.get(k).text, he.get(k).trailingName));
        assertEquals("a superset's name stays (the exercise changes every set)", "x · " + bench[0], WorkoutCopy.viewText("x · " + bench[0], null));
    }

    // ---- the hero ------------------------------------------------------------------------------

    static int hero(int widthDp, float scale) {
        return WorkoutCopy.expandedHeroDp(WorkoutNotifications.CHRONO_SAMPLE, WorkoutNotifications.EXPANDED_TIME_DP, widthDp, "הבא: סט 3/4 · 80 ק״ג × 8", 18f * scale);
    }

    /** The title column beside the hero, with the measured margins (API 36, s21). */
    static float column(int widthDp, int heroDp, int glyphs) {
        return widthDp - WorkoutCopy.EXPANDED_MARGINS_DP - WorkoutCopy.HERO_GAP_DP - glyphs * WorkoutCopy.HERO_EM * heroDp;
    }

    @Test
    public void theExpandedHeroYieldsOnlyWhereTheTitleWouldNotFit() {
        assertEquals("411 dp keeps the directive's 56 dp", 56, hero(411, 1f));
        assertEquals(56, hero(411, 1.15f));
        assertEquals("unknown width: 56", 56, hero(0, 1f));
        int h384 = hero(384, 1f);
        assertTrue("384 dp: within a few dp of 56 (" + h384 + ")", h384 >= 52 && h384 <= 56);
        assertTrue(hero(384, 1.15f) < h384);
        int h360 = hero(360, 1f);
        assertTrue("360 dp: smaller, still twice the title (" + h360 + ")", h360 < 56 && h360 >= WorkoutCopy.HERO_FLOOR_DP);
        assertTrue(hero(360, 1.15f) >= WorkoutCopy.HERO_FLOOR_DP);
        // what it buys: "הבא: סט 3/4" (about 95 dp at 18 dp) fits beside the countdown at every width and scale
        for (int w : new int[] { 360, 384, 411 }) {
            for (float sc : new float[] { 1f, 1.15f }) {
                float need = 11 * WorkoutCopy.TITLE_EM * 18f * sc;
                assertTrue(w + " dp × " + sc + ": " + column(w, hero(w, sc), 5) + " ≥ " + need, column(w, hero(w, sc), 5) >= need);
            }
        }
        // the 56 dp countdown at 360 dp left 72 dp: the title was cut to "סט …/2"
        assertTrue(column(360, 56, 5) < 11 * WorkoutCopy.TITLE_EM * 18f);
        // a long GO load keeps its own smaller size and never grows
        assertEquals(32, WorkoutCopy.expandedHeroDp("102.5×12", WorkoutCopy.expandedHeroDp("102.5×12"), 360, "עכשיו: סט 3/4 · 102.5 ק״ג × 12", 18f));
        assertEquals(56, WorkoutCopy.expandedHeroDp("80×8", 56, 411, "עכשיו: סט 3/4 · 80 ק״ג × 8", 18f));
        assertNotEquals(56, WorkoutCopy.expandedHeroDp("80×8", 56, 360, "עכשיו: סט 3/4 · 80 ק״ג × 8", 20.7f));
    }
}
