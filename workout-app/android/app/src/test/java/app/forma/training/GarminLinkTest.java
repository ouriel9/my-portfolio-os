package app.forma.training;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.Map;
import org.junit.Test;

/** GarminLink's pure rules (AC-U10): the 1.5 s same-command dedupe of a watch press delivered twice. */
public class GarminLinkTest {

    static final long NOW = 9_000_000L;

    static WorkoutWatch.Message cmd(Object... kv) {
        Map<String, Object> m = new HashMap<>();
        m.put("t", "cmd");
        m.put("p", 1);
        for (int k = 0; k < kv.length; k += 2) m.put((String) kv[k], kv[k + 1]);
        return WorkoutWatch.parse(m);
    }

    @Test
    public void theSameCommandWithin1500msIsADuplicate() {
        WorkoutWatch.Message a = cmd("c", "finish", "rv", 5);
        WorkoutWatch.Message again = cmd("c", "finish", "rv", 5);
        assertTrue(GarminLink.isDuplicate(a, NOW, again, NOW));
        assertTrue(GarminLink.isDuplicate(a, NOW, again, NOW + GarminLink.DEDUPE_MS - 1));
        assertFalse(GarminLink.isDuplicate(a, NOW, again, NOW + GarminLink.DEDUPE_MS)); // a real second press
        assertFalse(GarminLink.isDuplicate(null, 0L, again, NOW)); // nothing before
        assertFalse(GarminLink.isDuplicate(a, NOW, null, NOW));
        assertFalse(GarminLink.isDuplicate(a, NOW, again, NOW - 1)); // the clock went back: not trusted
    }

    @Test
    public void anotherValueRevisionOrSetIsNotADuplicate() {
        // Values, not deltas (V3-SPEC §5.1): two quick UP presses send 9 then 10, never dropped.
        WorkoutWatch.Message nine = cmd("c", "reps", "v", 9, "rv", 5);
        assertFalse(GarminLink.isDuplicate(nine, NOW, cmd("c", "reps", "v", 10, "rv", 5), NOW + 200));
        assertTrue(GarminLink.isDuplicate(nine, NOW, cmd("c", "reps", "v", 9.0, "rv", 5L), NOW + 200));
        // A new state revision: the same button on a newer screen.
        assertFalse(GarminLink.isDuplicate(cmd("c", "finish", "rv", 5), NOW, cmd("c", "finish", "rv", 6), NOW + 200));
        // v3 log on another set, and nreps on another set or to another value.
        WorkoutWatch.Message log = cmd("c", "log", "rv", 7, "sk", 1);
        assertTrue(GarminLink.isDuplicate(log, NOW, cmd("c", "log", "rv", 7, "sk", 1), NOW + 500));
        assertFalse(GarminLink.isDuplicate(log, NOW, cmd("c", "log", "rv", 7, "sk", 2), NOW + 500));
        WorkoutWatch.Message n7 = cmd("c", "nreps", "v", 7, "rv", 7, "sk", 2);
        assertFalse(GarminLink.isDuplicate(n7, NOW, cmd("c", "nreps", "v", 8, "rv", 7, "sk", 2), NOW + 300));
        assertFalse(GarminLink.isDuplicate(n7, NOW, cmd("c", "nreps", "v", 7, "rv", 7, "sk", 3), NOW + 300));
        // Another command on the same revision.
        assertFalse(GarminLink.isDuplicate(cmd("c", "start", "rv", 7), NOW, cmd("c", "undo", "rv", 7), NOW + 100));
    }
}
