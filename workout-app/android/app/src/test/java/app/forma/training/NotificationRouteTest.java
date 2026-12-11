package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;

import org.junit.Test;

/**
 * The routes a notification may open are hash paths. wouter's hash location keeps a "?query" in
 * the path, so no route matches it: the live activity's End opens /activity/live/end (a path).
 */
public class NotificationRouteTest {

    @Test
    public void liveEndIsAPathNotAQuery() {
        assertEquals("/activity/live/end", LiveActivityNotifications.ROUTE_LIVE_END);
        assertFalse(LiveActivityNotifications.ROUTE_LIVE_END.contains("?"));
        assertFalse(LiveActivityNotifications.ROUTE_LIVE.contains("?"));
    }

    @Test
    public void routeOfAcceptsTheNotificationRoutesOnly() {
        assertEquals("/focus", WorkoutSessionPlugin.routeOf(WorkoutNotifications.ROUTE_FOCUS));
        assertEquals("/activity/live", WorkoutSessionPlugin.routeOf(LiveActivityNotifications.ROUTE_LIVE));
        assertEquals("/activity/live/end", WorkoutSessionPlugin.routeOf(LiveActivityNotifications.ROUTE_LIVE_END));
        assertNull(WorkoutSessionPlugin.routeOf("/settings"));
        assertNull(WorkoutSessionPlugin.routeOf("/activity/live?end=1"));
        assertNull(WorkoutSessionPlugin.routeOf((String) null));
    }
}
