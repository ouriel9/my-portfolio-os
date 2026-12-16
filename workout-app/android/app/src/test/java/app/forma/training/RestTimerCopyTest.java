package app.forma.training;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

/** The rest-timer tool's v3 copy (V3-WORKOUT-UX §4.17): locale, cleaned JS text, the buttons. */
public class RestTimerCopyTest {

    static final WorkoutBidiTest.XmlStrings HE = WorkoutBidiTest.HE;
    static final WorkoutBidiTest.XmlStrings EN = WorkoutBidiTest.EN;
    static final WorkoutBidiTest.XmlStrings FR = WorkoutBidiTest.FR;

    @Test
    public void theLocaleComesFromThePatchElseFromTheText() {
        assertEquals("he", RestTimerNotifications.normalizeLocale("he"));
        assertEquals("he", RestTimerNotifications.normalizeLocale("iw-IL"));
        assertEquals("en", RestTimerNotifications.normalizeLocale("en-US"));
        assertEquals("", RestTimerNotifications.normalizeLocale(null));
        assertEquals("en", RestTimerNotifications.localeOf("en", "מנוחה · סקוואט", ""));
        assertEquals("he", RestTimerNotifications.localeOf("", "מנוחה · סקוואט", ""));
        assertEquals("he", RestTimerNotifications.localeOf("", "", "הבא: סט 3"));
        assertEquals("en", RestTimerNotifications.localeOf("", "Rest · Squat", "Next: set 3 · 80 kg × 8"));
        // 3.2.0: French
        assertEquals("fr", RestTimerNotifications.normalizeLocale("fr"));
        assertEquals("fr", RestTimerNotifications.normalizeLocale("fr-FR"));
        assertEquals("en", RestTimerNotifications.normalizeLocale("de"));
        assertEquals("fr", RestTimerNotifications.localeOf("fr", "Repos · Squat", ""));
        assertEquals("he", RestTimerNotifications.localeOf("", "מנוחה · סקוואט", "Suivant : série 3"));
    }

    @Test
    public void jsTextLosesItsIsolatesAndKeepsItsUnitsJoined() {
        // v2 wrapped numbers in isolates (the E6 bug); v3 shows plain text (B2)
        String body = "הבא: סט ⁦3/4⁩ · ⁨80 ק״ג × 8⁩";
        String clean = RestTimerNotifications.clean(body);
        for (int i = 0; i < clean.length(); i++) assertFalse("control at " + i, WorkoutBidi.isControl(clean.charAt(i)));
        assertEquals("הבא: סט 3/4 · 80" + WorkoutBidi.NBSP + "ק״ג × 8", clean);
        assertEquals("", RestTimerNotifications.clean(null));
    }

    @Test
    public void theButtonsAreMoreLessEndAndPausedResumeEnd() {
        assertArrayEquals(new String[] { "rt_action_more", "rt_action_less", "rt_action_end" }, RestTimerNotifications.buttonKeys(false));
        assertArrayEquals(new String[] { "rt_action_resume", "rt_action_end" }, RestTimerNotifications.buttonKeys(true));
        assertEquals("עוד 30\u00A0שנ׳", HE.get("rt_action_more"));
        assertEquals("פחות 15\u00A0שנ׳", HE.get("rt_action_less"));
        assertEquals("סיום מנוחה", HE.get("rt_action_end"));
        assertEquals("המשך", HE.get("rt_action_resume"));
        assertEquals("עוד 30", HE.get("rt_pill_more"));
        assertEquals("המנוחה נגמרה", HE.get("rt_over_title"));
        assertEquals("+30\u00A0s", EN.get("rt_action_more"));
        assertEquals("End rest", EN.get("rt_action_end"));
        assertEquals("+30\u00A0s", FR.get("rt_action_more"));
        assertEquals("\u221215\u00A0s", FR.get("rt_action_less"));
        assertEquals("Finir le repos", FR.get("rt_action_end"));
        assertEquals("Reprendre", FR.get("rt_action_resume"));
        assertEquals("+30", FR.get("rt_pill_more"));
        assertEquals("Repos terminé", FR.get("rt_over_title"));
        assertEquals(30, RestTimerNotifications.MORE_SEC);
        assertEquals(15, RestTimerNotifications.LESS_SEC);
    }

    @Test
    public void hebrewTimerCopyHasNoSignedNumbers() {
        for (String key : new String[] { "rt_action_more", "rt_action_less", "rt_action_end", "rt_action_resume", "rt_pill_more", "rt_over_title", "rt_paused", "rt_title_plain", "rt_ch_countdown", "rt_ch_countdown_desc" }) {
            String he = HE.get(key);
            assertFalse(key + ": " + he, WorkoutBidi.hasSignedNumber(he));
            assertFalse(key, WorkoutBidi.strip(he).length() != he.length());
            assertFalse(key + " in English", EN.get(key).isEmpty());
            assertFalse(key + " in French", FR.get(key).isEmpty());
            assertFalse(key + " in French: no bidi control", WorkoutBidi.hasControl(FR.get(key)));
        }
    }

    @Test
    public void theTextLineAndTitle() {
        RestTimerNotifications.State s = new RestTimerNotifications.State();
        s.active = true;
        s.title = "";
        s.body = "⁨הבא: סט 3 · 80 ק״ג × 8⁩";
        assertEquals("מנוחה", RestTimerNotifications.countdownTitle(HE, s));
        assertEquals("Rest", RestTimerNotifications.countdownTitle(EN, s));
        assertEquals("הבא: סט 3 · 80" + WorkoutBidi.NBSP + "ק״ג × 8", RestTimerNotifications.countdownText(HE, s));
        s.pausedLeftSec = 42;
        assertTrue(s.paused());
        assertEquals("בהשהיה · הבא: סט 3 · 80" + WorkoutBidi.NBSP + "ק״ג × 8", RestTimerNotifications.countdownText(HE, s));
        s.body = "";
        assertEquals("בהשהיה", RestTimerNotifications.countdownText(HE, s));
        // French
        assertEquals("Repos", RestTimerNotifications.countdownTitle(FR, s));
        assertEquals("En pause", RestTimerNotifications.countdownText(FR, s));
        s.body = "Suivant : série 3 · 80 kg × 8";
        assertEquals("En pause · Suivant : série 3 · 80" + WorkoutBidi.NBSP + "kg × 8", RestTimerNotifications.countdownText(FR, s));
    }
}
