package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.json.JSONObject;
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

    /** 3.2.0: the card's language is 'he' (the default), 'en' or 'fr'; its words come from values-fr. */
    @Test
    public void theLocaleIsHebrewEnglishOrFrench() throws Exception {
        assertEquals("fr", LiveActivityNotifications.State.fromJson(new JSONObject().put("sid", "a1").put("locale", "fr")).locale);
        assertEquals("en", LiveActivityNotifications.State.fromJson(new JSONObject().put("sid", "a1").put("locale", "en")).locale);
        assertEquals("he", LiveActivityNotifications.State.fromJson(new JSONObject().put("sid", "a1").put("locale", "xx")).locale);
        assertEquals("he", LiveActivityNotifications.State.fromJson(new JSONObject().put("sid", "a1")).locale);
        LiveActivityNotifications.State st = LiveActivityNotifications.State.fromJson(new JSONObject().put("sid", "a1").put("locale", "fr"));
        st.merge(new JSONObject().put("label", "Tennis · Double").put("pausedAt", CHECK).put("startedAt", CHECK - 3_600_000L));
        assertEquals("fr", st.locale); // a partial update without locale keeps it
        WorkoutCopy.Strings fr = WorkoutBidiTest.FR;
        assertEquals("Tennis · Double · En pause", LiveActivityNotifications.title(fr, st));
        assertEquals("Temps actif 1:00:00", LiveActivityNotifications.text(fr, st, CHECK + 5_000L));
        assertEquals("45 min", LiveActivityNotifications.duration(fr, 45L * 60_000L));
        assertEquals("2 h", LiveActivityNotifications.duration(fr, 125L * 60_000L));
        assertEquals("3 h", LiveActivityNotifications.duration(fr, 190L * 60_000L));
        assertEquals(java.util.Locale.FRENCH, WorkoutNotifications.resourceLocale("fr"));
        assertEquals(java.util.Locale.ENGLISH, WorkoutNotifications.resourceLocale("en"));
        assertEquals("iw", WorkoutNotifications.resourceLocale("he").getLanguage().replace("he", "iw"));
    }
}
