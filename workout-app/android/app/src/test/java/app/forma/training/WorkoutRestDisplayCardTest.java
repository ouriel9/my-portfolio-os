package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

/**
 * 3.2.0 (requests §9 and §16, DECISIONS D57 and D63, V3-WORKOUT-UX §4.6): the workout card's rest
 * count and its overtime.
 *
 * <ul>
 *   <li>REST counts down to the end (the default) or, with {@code rd} bit 1, up from the moment that
 *       reads 0:00 ({@code total − left}, as the app's restClock); bit 2 shows "/ 02:00" under the
 *       count in the CLASSIC expanded card. The LIVE header and chip follow the direction.</li>
 *   <li>Past the end the hero counts the overtime up from the rest's end with the system
 *       chronometer, formatted "+%s" ("+00:26"), in both directions and without the total; the
 *       buttons and the GO colour stay, and the LIVE chip keeps "סט 3".</li>
 * </ul>
 */
public class WorkoutRestDisplayCardTest {

    static final long T0 = WorkoutMirrorTest.T0;

    /** b1 logged at {@code at}: REST before b2 (120 s), with the given rest display. */
    static WorkoutMirror resting(int rd, long at) {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        p.restDisplay = rd;
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        WorkoutCycleCardTest.card(m, WorkoutMirror.C_START, "w1", T0);
        WorkoutCycleCardTest.card(m, WorkoutMirror.C_LOG, "w1", T0 + 20_000L);
        WorkoutCycleCardTest.card(m, WorkoutMirror.C_START, "b1", at - 30_000L);
        WorkoutCycleCardTest.card(m, WorkoutMirror.C_LOG, "b1", at);
        return m;
    }

    static WorkoutCopy.Card card(WorkoutMirror m, long now, boolean live) {
        return new WorkoutCopy(WorkoutBidiTest.HE, "he").card(WorkoutLiveView.of(m, now), live, false);
    }

    /** The cursor step's Hebrew name, as the card shows it. */
    static String name(WorkoutMirror m) {
        return WorkoutBidi.strip(m.plan().steps.get(m.state().stepIndex).exercise.get("he"));
    }

    static final long AT = T0 + 400_000L;
    static final long ENDS = AT + 120_000L;

    @Test
    public void theRestCountsDownByDefault() {
        WorkoutCopy.Card c = card(resting(0, AT), AT + 38_000L, false);
        assertEquals(WorkoutCopy.TONE_REST, c.tone);
        assertEquals(Long.valueOf(ENDS), c.heroChronoAt);
        assertTrue(c.heroCountDown);
        assertNull("the system's own digits", c.heroFormat);
        assertEquals("", c.heroTotal);
        assertTrue(c.heroTicks());
        assertEquals(c.heroChronoAt, c.whenAt);
        assertTrue(c.whenCountDown);
    }

    @Test
    public void countingUpStartsWhereTheShownTimeIsZero() {
        WorkoutCopy.Card c = card(resting(WorkoutCopy.RD_UP, AT), AT + 38_000L, false);
        assertEquals("the rest's start: total − left", Long.valueOf(ENDS - 120_000L), c.heroChronoAt);
        assertFalse(c.heroCountDown);
        assertEquals("", c.heroTotal);
        // LIVE: the header and the chip count up too
        WorkoutCopy.Card live = card(resting(WorkoutCopy.RD_UP, AT), AT + 38_000L, true);
        assertEquals(Long.valueOf(ENDS - 120_000L), live.whenAt);
        assertFalse(live.whenCountDown);
        assertNull("the chronometer is the chip", live.chip);
    }

    @Test
    public void moreRestKeepsTheCountUpOnTotalMinusLeft() {
        WorkoutMirror m = resting(WorkoutCopy.RD_UP | WorkoutCopy.RD_TOTAL, AT);
        m.press(WorkoutMirror.C_ADJUST_REST, 30.0, "b2", null, null, false, AT + 60_000L, WorkoutMirror.SRC_NOTIFICATION);
        WorkoutCopy.Card c = card(m, AT + 61_000L, false);
        // 150 s in all, 89 s left: the count reads 61 s and the length 02:30
        long shownMs = AT + 61_000L - c.heroChronoAt;
        assertEquals(61_000L, shownMs);
        assertEquals("/ 02:30", c.heroTotal);
    }

    @Test
    public void theLengthShowsUnderTheCountInTheClassicCardOnly() {
        WorkoutCopy.Card c = card(resting(WorkoutCopy.RD_TOTAL, AT), AT + 38_000L, false);
        assertEquals(Long.valueOf(ENDS), c.heroChronoAt);
        assertTrue(c.heroCountDown);
        assertEquals("/ 02:00", c.heroTotal);
        assertEquals("LIVE has its progress bar for the length", "", card(resting(WorkoutCopy.RD_TOTAL, AT), AT + 38_000L, true).heroTotal);
    }

    @Test
    public void pastTheEndTheHeroCountsTheOvertimeUp() {
        for (int rd = 0; rd <= 3; rd++) {
            WorkoutMirror m = resting(rd, AT);
            WorkoutCopy.Card c = card(m, ENDS + 26_000L, false);
            assertEquals(WorkoutCopy.TONE_GO, c.tone);
            assertEquals("from the rest's end", Long.valueOf(ENDS), c.heroChronoAt);
            assertFalse(c.heroCountDown);
            assertEquals("+00:26", WorkoutCopy.OVER_FORMAT, c.heroFormat);
            assertEquals("no total in overtime (rd " + rd + ")", "", c.heroTotal);
            assertTrue("a ticking hero although the LIVE chip is set", c.heroTicks());
            assertEquals("סט 2", c.chip);
            // the line says what happened; the hero has the count (no second chronometer)
            assertNull(c.textChronoFrom);
            assertEquals(WorkoutBidiTest.HE.get("ws_text_go_late", name(m)), c.text);
            // the buttons stay: ▶ Start set 2, +30 s
            assertEquals(WorkoutCopy.K_START, c.actions.get(0).kind);
            assertEquals(WorkoutCopy.K_MORE, c.actions.get(1).kind);
            assertEquals(WorkoutCopy.K_START, c.pill.kind);
        }
        // LIVE: the header counts up from the end, the chip keeps the set
        WorkoutMirror lm = resting(0, AT);
        WorkoutCopy.Card live = card(lm, ENDS + 26_000L, true);
        assertEquals(Long.valueOf(ENDS), live.whenAt);
        assertFalse(live.whenCountDown);
        assertEquals("סט 2", live.chip);
        assertEquals(WorkoutBidiTest.HE.get("ws_text_go_late", name(lm)), live.text);
    }

    @Test
    public void theFirstSecondAfterTheEndIsOvertimeToo() {
        WorkoutCopy.Card c = card(resting(0, AT), ENDS + 200L, false);
        assertEquals(WorkoutCopy.OVER_FORMAT, c.heroFormat);
        assertEquals(Long.valueOf(ENDS), c.heroChronoAt);
    }

    @Test
    public void aGoWithoutARestKeepsItsLoadHero() {
        WorkoutMirror m = WorkoutMirrorTest.started(WorkoutMirrorTest.benchCurl());
        WorkoutCopy.Card first = card(m, T0 + 1_000L, false);
        assertNull(first.heroFormat);
        assertFalse(first.heroTicks());
        assertEquals("40×8", first.heroText);
        // a 0 s transition (superset): straight on, no overtime
        WorkoutMirror ss = WorkoutMirrorTest.started(WorkoutMirrorTest.superset());
        WorkoutCycleCardTest.card(ss, WorkoutMirror.C_START, "a1", T0);
        WorkoutCycleCardTest.card(ss, WorkoutMirror.C_LOG, "a1", T0 + 20_000L);
        WorkoutCopy.Card next = card(ss, T0 + 30_000L, false);
        assertNull(next.heroFormat);
        assertFalse(next.heroTicks());
    }

    @Test
    public void theNextExerciseAfterARestCountsItsOvertimeToo() {
        WorkoutMirror m = resting(0, AT);
        WorkoutCycleCardTest.card(m, WorkoutMirror.C_START, "b2", ENDS + 1_000L);
        WorkoutCycleCardTest.card(m, WorkoutMirror.C_LOG, "b2", ENDS + 31_000L);
        // b2 → c1: the bench's REST_BETWEEN is the step's own 120 s
        WorkoutLiveView v = WorkoutLiveView.of(m, ENDS + 31_000L + 125_000L);
        assertTrue(v.goState() && v.intro && v.afterRest());
        WorkoutCopy.Card c = new WorkoutCopy(WorkoutBidiTest.HE, "he").card(v, false, false);
        assertEquals(WorkoutCopy.OVER_FORMAT, c.heroFormat);
        assertEquals(v.goAt, c.heroChronoAt);
    }

    @Test
    public void theChronometersOwnDigits() {
        assertEquals("00:26", WorkoutCopy.chronoClock(26));
        assertEquals("02:00", WorkoutCopy.chronoClock(120));
        assertEquals("1:05:00", WorkoutCopy.chronoClock(3900));
        assertEquals("/ 02:00", WorkoutCopy.restTotalText(120, WorkoutCopy.RD_TOTAL));
        assertEquals("", WorkoutCopy.restTotalText(120, WorkoutCopy.RD_UP));
        assertEquals("", WorkoutCopy.restTotalText(0, 3));
        assertEquals(10_000L, WorkoutCopy.restChronoAt(10_000L, 90, 0, 5_000L));
        assertEquals(1_000L, WorkoutCopy.restChronoAt(91_000L, 90, WorkoutCopy.RD_UP, 5_000L));
        assertEquals("never after now", 5_000L, WorkoutCopy.restChronoAt(91_000L, 0, WorkoutCopy.RD_UP, 5_000L));
        assertEquals("+00:00", WorkoutNotifications.OVER_SAMPLE);
        assertEquals("the system's \"+%s\" puts the sign before its MM:SS", "+00:26", WorkoutCopy.OVER_FORMAT.replace("%s", WorkoutCopy.chronoClock(26)));
    }

    @Test
    public void theRestTimerToolFollowsTheSameDirection() {
        RestTimerNotifications.State s = new RestTimerNotifications.State();
        s.active = true;
        s.endsAt = 200_000L;
        s.totalSec = 90;
        assertEquals(200_000L, RestTimerNotifications.chronoAt(s, 150_000L));
        s.restDisplay = WorkoutCopy.RD_UP;
        assertEquals(110_000L, RestTimerNotifications.chronoAt(s, 150_000L));
        s.restDisplay = WorkoutCopy.RD_UP | WorkoutCopy.RD_TOTAL;
        assertEquals("/ 01:30", WorkoutCopy.restTotalText(s.totalSec, s.restDisplay));
    }
}
