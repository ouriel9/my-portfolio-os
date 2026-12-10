package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

/**
 * 3.0.1 (docs/V3-WORKOUT-UX.md §4.6 / §4.7): the card's big button and pill work in two taps per
 * set. Outside a set (REST, every GO variant) the first action is "▶ התחלת סט 3" ({@code start {id}},
 * {@link WorkoutCopy#REQ_START}); in a set it is "✓ סט 3 בוצע" ({@code log {id}}). Undo is never the
 * first action or the pill; a timed hold keeps "▶ החזקה 3" then "■ סיום החזקה".
 */
public class WorkoutCycleCardTest {

    static final long T0 = WorkoutMirrorTest.T0;

    static WorkoutCopy.Card card(WorkoutMirror m, long now, String locale) {
        WorkoutCopy copy = new WorkoutCopy("he".equals(locale) ? WorkoutBidiTest.HE : WorkoutBidiTest.EN, locale);
        return copy.card(WorkoutLiveView.of(m, now), false, false);
    }

    static void card(WorkoutMirror m, String c, String id, long at) {
        m.press(c, null, id, null, null, false, at, WorkoutMirror.SRC_NOTIFICATION);
    }

    static void assertNoUndo(WorkoutCopy.Card c) {
        assertNotEquals(WorkoutMirror.C_UNDO, c.pill.c);
        for (WorkoutCopy.Action a : c.actions) assertNotEquals("no undo on the card outside DONE", WorkoutMirror.C_UNDO, a.c);
    }

    static void assertStart(WorkoutCopy.Card c, String setId, int setNo) {
        WorkoutCopy.Action a = c.actions.get(0);
        assertEquals(WorkoutCopy.K_START, a.kind);
        assertEquals(WorkoutMirror.C_START, a.c);
        assertEquals(WorkoutCopy.REQ_START, a.req);
        assertEquals(setId, a.id);
        assertEquals("▶ התחלת סט " + setNo, a.label);
        assertEquals(WorkoutCopy.K_START, c.pill.kind);
        assertEquals(WorkoutMirror.C_START, c.pill.c);
        assertEquals(WorkoutCopy.REQ_PILL, c.pill.req);
        assertEquals(setId, c.pill.id);
        assertEquals("▶ סט " + setNo, c.pill.label);
        assertNoUndo(c);
    }

    @Test
    public void theCycleOnTheCard_startThenDone_restThenStart() {
        WorkoutMirror m = WorkoutMirrorTest.started(WorkoutMirrorTest.benchCurl());
        long t = T0;
        // GO · intro, the first set: start, with the weight steps (no +30, no log fewer)
        WorkoutCopy.Card c = card(m, t + 1_000L, "he");
        assertStart(c, "w1", 1);
        for (WorkoutCopy.Action a : c.actions) assertNotEquals(WorkoutCopy.K_FEWER, a.kind);

        card(m, WorkoutMirror.C_START, "w1", t += 1_000L);
        // In set: the set clock counts up, "✓ סט 1 בוצע" then "✓ רק 7 חזרות"
        c = card(m, t + 10_000L, "he");
        assertEquals(WorkoutCopy.TONE_HOLD, c.tone);
        assertEquals(Long.valueOf(t), c.heroChronoAt);
        assertFalse(c.heroCountDown);
        assertEquals(Long.valueOf(t), c.whenAt);
        assertNull("the chronometer is the LIVE chip", c.chip);
        assertTrue(c.title, c.title.startsWith("בסט "));
        assertEquals(2, c.actions.size());
        assertEquals(WorkoutCopy.K_LOG, c.actions.get(0).kind);
        assertEquals(WorkoutMirror.C_LOG, c.actions.get(0).c);
        assertEquals(WorkoutCopy.REQ_LOG, c.actions.get(0).req);
        assertEquals("w1", c.actions.get(0).id);
        assertEquals("✓ סט 1 בוצע", c.actions.get(0).label);
        assertEquals(WorkoutCopy.K_FEWER, c.actions.get(1).kind);
        assertEquals(Double.valueOf(7), c.actions.get(1).r);
        assertEquals("✓ סט 1", c.pill.label);
        assertEquals(WorkoutMirror.C_LOG, c.pill.c);
        assertNoUndo(c);

        card(m, WorkoutMirror.C_LOG, "w1", t += 30_000L);
        // REST, at once: start the next set (no undo window), +30 s, the reps correction
        c = card(m, t + 500L, "he");
        assertEquals(WorkoutCopy.TONE_REST, c.tone);
        assertStart(c, "b1", 1);
        assertEquals(3, c.actions.size());
        assertEquals(WorkoutCopy.K_MORE, c.actions.get(1).kind);
        assertEquals(WorkoutCopy.K_REPS, c.actions.get(2).kind);

        // GO · late: start and +30 s
        c = card(m, t + 200_000L, "he");
        assertEquals(WorkoutCopy.TONE_GO, c.tone);
        assertStart(c, "b1", 1);
        assertEquals(2, c.actions.size());
        assertEquals(WorkoutCopy.K_MORE, c.actions.get(1).kind);

        card(m, WorkoutMirror.C_START, "b1", t += 200_000L);
        c = card(m, t + 5_000L, "en");
        assertEquals("✓ Set 1 done", c.actions.get(0).label);
        assertTrue(c.title, c.title.startsWith("In set "));
    }

    @Test
    public void theLastSetSaysSoInSet() {
        WorkoutMirror m = WorkoutMirrorTest.started(WorkoutMirrorTest.benchCurl());
        long t = T0;
        for (String id : new String[] { "w1", "b1" }) {
            card(m, WorkoutMirror.C_START, id, t += 200_000L);
            card(m, WorkoutMirror.C_LOG, id, t += 30_000L);
        }
        card(m, WorkoutMirror.C_START, "b2", t += 200_000L);
        assertTrue(card(m, t + 1_000L, "he").title.startsWith("בסט האחרון "));
        assertTrue(card(m, t + 1_000L, "en").title.startsWith("In the last set "));
    }

    @Test
    public void aSupersetGoesFromDoneStraightToTheNextStart() {
        WorkoutMirror m = WorkoutMirrorTest.started(WorkoutMirrorTest.superset());
        card(m, WorkoutMirror.C_START, "a1", T0);
        card(m, WorkoutMirror.C_LOG, "a1", T0 + 20_000L);
        WorkoutCopy.Card c = card(m, T0 + 20_000L, "he");
        assertEquals(WorkoutCopy.TONE_GO, c.tone);
        assertStart(c, "b1", 1);
        assertEquals("no +30 s in a 0 s transition", 1, c.actions.size());
    }

    @Test
    public void aTimedHoldKeepsItsStartAndEnd() {
        WorkoutMirror.Step plank = WorkoutMirrorTest.step("p1", 0, 0, "Plank", 1, 2, "normal", null, null, 60);
        plank.durationSec = 45;
        WorkoutMirror.Step plank2 = WorkoutMirrorTest.step("p2", 0, 1, "Plank", 2, 2, "normal", null, null, 0);
        plank2.durationSec = 45;
        WorkoutMirror m = WorkoutMirrorTest.started(WorkoutMirrorTest.plan(1, plank, plank2));
        WorkoutCopy.Card c = card(m, T0 + 1_000L, "he");
        assertEquals(WorkoutCopy.K_HOLD_START, c.actions.get(0).kind);
        assertEquals(WorkoutMirror.C_LOG, c.actions.get(0).c);
        assertEquals("▶ החזקה 1", c.actions.get(0).label);
        card(m, WorkoutMirror.C_LOG, "p1", T0 + 2_000L);
        c = card(m, T0 + 10_000L, "he");
        assertEquals(WorkoutCopy.K_HOLD_END, c.actions.get(0).kind);
        assertEquals("■ סיום החזקה", c.actions.get(0).label);
        card(m, WorkoutMirror.C_LOG, "p1", T0 + 47_000L);
        c = card(m, T0 + 48_000L, "he");
        assertEquals("REST before a hold: the hold's start, no undo", WorkoutCopy.K_HOLD_START, c.actions.get(0).kind);
        assertNoUndo(c);
    }

    @Test
    public void startAndDoneUseTheirOwnPendingIntents() {
        // the data URI (command + set) tells the pill's start and log apart under REQ_PILL
        WorkoutMirror m = WorkoutMirrorTest.started(WorkoutMirrorTest.benchCurl());
        WorkoutCopy.Card go = card(m, T0 + 1_000L, "he");
        card(m, WorkoutMirror.C_START, "w1", T0 + 2_000L);
        WorkoutCopy.Card in = card(m, T0 + 10_000L, "he");
        assertEquals(go.pill.req, in.pill.req);
        assertNotEquals(go.pill.c, in.pill.c);
        assertNotEquals(go.actions.get(0).req, in.actions.get(0).req);
        assertEquals(WorkoutNotifications.actionIcon(WorkoutCopy.K_RESUME), WorkoutNotifications.actionIcon(WorkoutCopy.K_START));
    }
}
