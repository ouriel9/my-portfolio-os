package app.forma.training;

import static org.junit.Assert.assertEquals;

import org.junit.Test;

/** Hebrew notification text: signed numbers get an LTR isolate, nothing else is touched. */
public class WorkoutBidiTest {

    private static final String LRI = "⁦";
    private static final String PDI = "⁩";

    @Test
    public void signedNumbersAreIsolatedInHebrewOnly() {
        assertEquals(LRI + "+30" + PDI, WorkoutNotifications.isolateSigned("+30", true));
        assertEquals("+30s", WorkoutNotifications.isolateSigned("+30s", false));
        assertEquals("סט 2/4 · " + LRI + "+5" + PDI + " ק״ג × 8", WorkoutNotifications.isolateSigned("סט 2/4 · +5 ק״ג × 8", true));
        assertEquals(LRI + "−10" + PDI + " ק״ג", WorkoutNotifications.isolateSigned("−10 ק״ג", true));
    }

    @Test
    public void plainNumbersFractionsAndDashesStayAsTheyAre() {
        String s = "תרגיל 3/8 · 11/32";
        assertEquals(s, WorkoutNotifications.isolateSigned(s, true));
        assertEquals("80 ק״ג × 8", WorkoutNotifications.isolateSigned("80 ק״ג × 8", true));
        assertEquals("A-1", WorkoutNotifications.isolateSigned("A-1", true)); // not a sign: no space before
        assertEquals("", WorkoutNotifications.isolateSigned("", true));
    }

    @Test
    public void android16TextAddsWhatComesNextAndStaysIsolatedOnce() {
        String line = WorkoutNotifications.isolateSigned("סט 2/4 · +5 ק״ג × 8", true);
        String next = WorkoutNotifications.isolateSigned("הבא: סט 3/4 · +5 ק״ג × 8", true);
        String joined = WorkoutNotifications.withNext(line, next);
        assertEquals("סט 2/4 · " + LRI + "+5" + PDI + " ק״ג × 8 · הבא: סט 3/4 · " + LRI + "+5" + PDI + " ק״ג × 8", joined);
        assertEquals(joined, WorkoutNotifications.isolateSigned(joined, true));
        assertEquals("Set 2/4 · 80 kg × 8", WorkoutNotifications.withNext("Set 2/4 · 80 kg × 8", null)); // rest / last set
    }

    @Test
    public void alreadyIsolatedTextIsNotWrappedTwice() {
        String once = WorkoutNotifications.isolateSigned("הבא: +5 ק״ג", true);
        assertEquals(once, WorkoutNotifications.isolateSigned(once, true));
    }
}
