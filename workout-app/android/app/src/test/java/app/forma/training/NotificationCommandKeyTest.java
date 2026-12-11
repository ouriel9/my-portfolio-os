package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

import org.junit.Test;

/**
 * A button's PendingIntent identity (its data URI) carries the values it sends, so a re-render
 * with new absolute values (reps 7 -> 6, weight 82.5 -> 85) makes a new PendingIntent instead of
 * rewriting the extras of the one the shade still shows (FLAG_UPDATE_CURRENT): the second tap of
 * a double tap on the same rendering sends the same value again (V3-WORKOUT-UX §4.7).
 */
public class NotificationCommandKeyTest {

    @Test
    public void aButtonWithoutValuesKeepsTheSetBoundUri() {
        assertEquals("spotter-session://log/w1", WorkoutNotifications.commandKey("log", "w1", null, null, false, null));
        assertEquals("spotter-session://undo/-", WorkoutNotifications.commandKey("undo", "", null, null, false, null));
        assertEquals("spotter-session://pause/-", WorkoutNotifications.commandKey("pause", null, null, null, false, null));
    }

    @Test
    public void eachAbsoluteValueIsItsOwnPendingIntent() {
        String seven = WorkoutNotifications.commandKey("reps", "b1", 7.0, null, false, null);
        String six = WorkoutNotifications.commandKey("reps", "b1", 6.0, null, false, null);
        assertNotEquals(seven, six);
        assertEquals(seven, WorkoutNotifications.commandKey("reps", "b1", 7.0, null, false, null));
        assertEquals("spotter-session://reps/b1?v=7.0", seven);

        String up = WorkoutNotifications.commandKey("next", "b2", null, null, true, 82.5);
        assertNotEquals(up, WorkoutNotifications.commandKey("next", "b2", null, null, true, 85.0));
        assertNotEquals(up, WorkoutNotifications.commandKey("next", "b2", null, null, true, null));
        assertEquals("spotter-session://next/b2?w=82.5", up);

        assertEquals("spotter-session://log/b2?r=7.0", WorkoutNotifications.commandKey("log", "b2", null, 7.0, false, null));
        assertEquals("spotter-session://adjustRest/b2?v=30.0", WorkoutNotifications.commandKey("adjustRest", "b2", 30.0, null, false, null));
        assertEquals("spotter-session://next/b2?r=7.0&w=-", WorkoutNotifications.commandKey("next", "b2", null, 7.0, true, null));
    }

    @Test
    public void encodeMatchesUriEncode() {
        assertEquals("abc-_.~!'()*09", WorkoutNotifications.encode("abc-_.~!'()*09"));
        assertEquals("a%20b%2Fc%3F%26", WorkoutNotifications.encode("a b/c?&"));
        assertEquals("%D7%A9", WorkoutNotifications.encode("ש"));
    }
}
