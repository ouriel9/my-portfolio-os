package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

/**
 * The pure decisions of the session ↔ rest timer coordination (WorkoutSession.covers /
 * timerOwnsCue), of native presses (WorkoutSession.pressGate), the stale-session alarm
 * (WorkoutSession.staleAlarmAt), of the Garmin app-info retry
 * (GarminLink.appInfoDue), and the colour contrast check of the colourised notification.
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
    public void aPressOnTheCardOfAForgottenWorkoutSavesItNativelyInsteadOfRevivingIt() {
        long touched = NOW - WorkoutSession.STALE_SESSION_MS - 1L; // 3 h + 1 ms ago
        assertEquals(WorkoutSession.PRESS_SAVE, WorkoutSession.pressGate(true, false, touched, NOW));
        assertEquals(WorkoutSession.PRESS_SAVE, WorkoutSession.pressGate(true, true, touched, NOW)); // suspended too
        // exactly 3 h is still the same workout
        assertEquals(WorkoutSession.PRESS_APPLY, WorkoutSession.pressGate(true, false, NOW - WorkoutSession.STALE_SESSION_MS, NOW));
        assertEquals(WorkoutSession.PRESS_APPLY, WorkoutSession.pressGate(true, false, TOUCHED, NOW));
        assertEquals(WorkoutSession.PRESS_APPLY, WorkoutSession.pressGate(true, false, 0L, NOW)); // never touched: not stale
    }

    @Test
    public void theStaleSessionAlarmGoesOffOnceTheSessionIsStale() {
        long at = WorkoutSession.staleAlarmAt(TOUCHED);
        assertEquals(TOUCHED + WorkoutSession.STALE_SESSION_MS + WorkoutSession.STALE_ALARM_SLACK_MS, at);
        // when it goes off (inexact alarms never go off early) the session is stale, so it is saved natively
        assertTrue(WorkoutSession.isStaleAt(TOUCHED, at));
        assertEquals(WorkoutSession.PRESS_SAVE, WorkoutSession.pressGate(true, false, TOUCHED, at));
        // not a moment before the 3 h are up
        assertFalse(WorkoutSession.isStaleAt(TOUCHED, TOUCHED + WorkoutSession.STALE_SESSION_MS));
        assertEquals(0L, WorkoutSession.staleAlarmAt(0L)); // never touched: never stale, no alarm
    }

    @Test
    public void aSuspendedSessionOrNoneIgnoresPresses() {
        // stepped back for a rest set in the classic view: its buttons must not act on the workout
        assertEquals(WorkoutSession.PRESS_IGNORE, WorkoutSession.pressGate(true, true, TOUCHED, NOW));
        assertEquals(WorkoutSession.PRESS_IGNORE, WorkoutSession.pressGate(false, false, TOUCHED, NOW));
        long stale = NOW - WorkoutSession.STALE_SESSION_MS - 1L;
        assertEquals(WorkoutSession.PRESS_IGNORE, WorkoutSession.pressGate(false, false, stale, NOW)); // nothing to end
    }

    @Test
    public void anAppInfoRequestWithoutAnAnswerIsNotRepeatedForFifteenSeconds() {
        assertTrue(GarminLink.appInfoDue(null, NOW));
        assertFalse(GarminLink.appInfoDue(NOW - 1_000L, NOW)); // a status poll a second later
        assertFalse(GarminLink.appInfoDue(NOW - GarminLink.APP_INFO_RETRY_MS + 1L, NOW));
        assertTrue(GarminLink.appInfoDue(NOW - GarminLink.APP_INFO_RETRY_MS, NOW)); // never answered: ask again
    }

    @Test
    public void noPhoneRestAlertWhileTheWatchAppIsOpen() {
        // The watch app buzzes itself; a phone alert would reach the watch again through Garmin Connect.
        assertEquals(WorkoutSession.ALERT_NONE, WorkoutSession.alertRoute(false, true));
        assertEquals(WorkoutSession.ALERT_NONE, WorkoutSession.alertRoute(true, true));
        // Without it: loud in the background, quiet while Spotter is on screen (its own cue plays).
        assertEquals(WorkoutSession.ALERT_LOUD, WorkoutSession.alertRoute(false, false));
        assertEquals(WorkoutSession.ALERT_QUIET, WorkoutSession.alertRoute(true, false));
    }

    @Test
    public void theWatchAppCountsAsOpenForAWhileAfterItsLastMessage() {
        long now = 10_000_000L; // elapsedRealtime
        assertFalse(GarminLink.watchAppOpenAt(0L, now)); // never heard from
        assertTrue(GarminLink.watchAppOpenAt(now, now));
        assertTrue(GarminLink.watchAppOpenAt(now - 30_000L, now)); // the last keepalive
        assertTrue(GarminLink.watchAppOpenAt(now - GarminLink.WATCH_APP_OPEN_MS, now)); // two keepalives lost
        assertFalse(GarminLink.watchAppOpenAt(now - GarminLink.WATCH_APP_OPEN_MS - 1L, now)); // closed
        assertFalse(GarminLink.watchAppOpenAt(now + 1_000L, now)); // from before a reboot (clock restarted)
        // Two keepalives (Session.mc ALIVE_MS = 30 s) fit, so one lost message never lets the phone alert too.
        assertTrue(GarminLink.WATCH_APP_OPEN_MS >= 2 * 30_000L);
    }

    @Test
    public void inkOnTheAccentIsReadableAndWhiteIsNot() {
        int accent = 0xFF7DD3F8; // ACCENT_HEX (src/features/timer/sync.ts) = ws_card_rest, the REST sky blue (3.0.1)
        int go = 0xFF4CC779; // ws_card_go
        assertEquals(21.0, WorkoutNotifications.contrast(0xFF000000, 0xFFFFFFFF), 0.01);
        assertEquals(1.0, WorkoutNotifications.contrast(accent, accent), 0.0001);
        // res/values/workout_session_colors.xml ws_ink / ws_ink_secondary
        assertTrue(WorkoutNotifications.contrast(0xFF1C1716, accent) >= 8.0);
        assertTrue(WorkoutNotifications.contrast(0xFF0F3047, accent) >= 7.0);
        // the LIVE chip on a light shade: ws_on_accent on the deeper sky ws_accent (values/)
        assertTrue(WorkoutNotifications.contrast(0xFF1C1716, 0xFF2A9DDC) >= 4.5);
        // REST is lighter than GO, so the two differ in lightness too, not only in hue (red-green colour vision)
        assertTrue(WorkoutNotifications.contrast(accent, go) >= 1.25);
        // the dark shade's white text would be unreadable on it: why the custom views get ink
        assertTrue(WorkoutNotifications.contrast(0xFFFFFFFF, accent) < 2.0); // 1.7 : 1
    }
}
