package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

/**
 * The pure decisions of the session ↔ rest timer coordination (WorkoutSession.covers /
 * timerOwnsCue) and the colour contrast check of the colourised notification.
 */
public class WorkoutSessionRulesTest {

    private static final long NOW = 1_800_000_000_000L;
    private static final long E = NOW + 90_000L; // the rest focus mode started
    private static final long TOUCHED = NOW - 5_000L;

    private static boolean covers(long mirrorRest, long jsRest, long timer) {
        return WorkoutSession.covers(true, TOUCHED, NOW, mirrorRest, jsRest, timer);
    }

    @Test
    public void theRestFocusModeStartedIsTheSessionsOwn() {
        assertTrue(covers(E, E, E));
        assertTrue(covers(E, E, E + 50)); // JS aligns the timer within 50 ms
        assertTrue(covers(E, E, E - WorkoutSession.SAME_REST_MS));
        assertFalse(covers(E, E, E + WorkoutSession.SAME_REST_MS + 1));
    }

    @Test
    public void pressesJsHasNotAppliedYetKeepTheRestCovered() {
        // [+30] in the notification: the notification shows E + 30 s, the timer still ends at E
        assertTrue(covers(E + 30_000L, E, E));
        // [Start set] in the notification: working (no rest shown), the timer still runs to E
        assertTrue(covers(0L, E, E));
        // JS applied the +30 and moved the timer
        assertTrue(covers(E + 30_000L, E + 30_000L, E + 30_000L));
    }

    @Test
    public void aRestStartedOutsideFocusModeKeepsItsOwnCountdownAndAlert() {
        long classic = NOW + 120_000L;
        // the session was left in a working phase
        assertFalse(covers(0L, 0L, classic));
        // the session still shows an older rest
        assertFalse(covers(E, E, classic));
        // +15 s in the classic view on the rest focus mode started
        assertFalse(covers(E, E, E + 15_000L));
    }

    @Test
    public void noSessionAStaleOneOrNoRunningRestCoversNothing() {
        assertFalse(WorkoutSession.covers(false, TOUCHED, NOW, E, E, E));
        assertFalse(covers(E, E, 0L)); // paused or no rest timer rest
        long stale = NOW - WorkoutSession.STALE_SESSION_MS - 1L;
        assertFalse(WorkoutSession.covers(true, stale, NOW, E, E, E));
        long recent = NOW - WorkoutSession.STALE_SESSION_MS + 60_000L;
        assertTrue(WorkoutSession.covers(true, recent, NOW, E, E, E));
        assertTrue(WorkoutSession.covers(true, 0L, NOW, E, E, E)); // never touched (fresh install): not stale
    }

    @Test
    public void theRestTimerGivesTheCueOnlyForARestTheSessionDoesNotShow() {
        assertFalse(WorkoutSession.timerOwnsCue(-1L, false)); // none, or it already ended with this rest
        assertFalse(WorkoutSession.timerOwnsCue(E, true)); // the same rest: the session alerts
        assertTrue(WorkoutSession.timerOwnsCue(E + 15_000L, false)); // changed in the classic view
        assertTrue(WorkoutSession.timerOwnsCue(0L, false)); // paused in the classic view
    }

    @Test
    public void inkOnTheAccentIsReadableAndWhiteIsNot() {
        int accent = 0xFFF6D236; // ACCENT_HEX (src/features/timer/sync.ts), the colourised background
        assertEquals(21.0, WorkoutNotifications.contrast(0xFF000000, 0xFFFFFFFF), 0.01);
        assertEquals(1.0, WorkoutNotifications.contrast(accent, accent), 0.0001);
        // res/values/workout_session_colors.xml ws_ink / ws_ink_secondary
        assertTrue(WorkoutNotifications.contrast(0xFF1C1716, accent) >= 11.9);
        assertTrue(WorkoutNotifications.contrast(0xFF483C1C, accent) >= 7.3);
        // the dark shade's white text would be unreadable on it: why the custom views get ink
        assertTrue(WorkoutNotifications.contrast(0xFFFFFFFF, accent) < 1.5);
    }
}
