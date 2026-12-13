package app.forma.training;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

/**
 * "Still going?" (7405, V3-WORKOUT-UX §4.16) is asked once per checkAt: JS re-sends the same
 * checkAt with every start (each app launch) and update (each pause or resume), and re-arming a
 * past checkAt fires the inexact alarm at once.
 */
public class LiveActivityCheckTest {

    static final long CHECK = 1_700_000_000_000L;

    @Test
    public void askedOncePerCheckAt() {
        assertTrue("not asked yet", LiveActivityNotifications.shouldAsk("a1", CHECK, null));
        String asked = LiveActivityNotifications.askedKey("a1", CHECK);
        assertFalse("the same activity and time: a pause, a resume or an app launch re-sends it", LiveActivityNotifications.shouldAsk("a1", CHECK, asked));
        assertTrue("a later checkAt (a new median) asks again", LiveActivityNotifications.shouldAsk("a1", CHECK + 60_000L, asked));
        assertTrue("another activity", LiveActivityNotifications.shouldAsk("a2", CHECK, asked));
        assertFalse("no checkAt: no question", LiveActivityNotifications.shouldAsk("a1", 0L, null));
    }
}
