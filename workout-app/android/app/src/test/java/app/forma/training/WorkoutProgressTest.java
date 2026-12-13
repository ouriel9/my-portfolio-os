package app.forma.training;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.Test;

/** Notification progress segments / points (Notification.ProgressStyle limits: 10 segments, 4 points). */
public class WorkoutProgressTest {

    static final long T0 = WorkoutMirrorTest.T0;

    @Test
    public void fallbackGroupsTheRemainingStepsPerExercise() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        WorkoutProgress g = WorkoutProgress.of(p, m.state());
        assertArrayEquals(new int[] {3, 1}, g.segments);
        assertEquals(4, g.max);
        assertEquals(0, g.progress);
        assertArrayEquals(new int[] {1, 2}, g.points); // set boundaries of the bench

        m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_NOTIFICATION);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_NOTIFICATION);
        g = WorkoutProgress.of(p, m.state());
        assertEquals(1, g.progress);
        assertEquals(4, g.max);
    }

    @Test
    public void fallbackPutsSetsLoggedBeforeThePlanIntoTheFirstSegment() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        p.steps.remove(0); // JS already logged the warm-up: the plan starts at b1
        WorkoutMirror.Snapshot s = WorkoutMirrorTest.ready(p, 3, 0, T0);
        s.setsDone = 1;
        s.setsTotal = 4;
        WorkoutProgress g = WorkoutProgress.of(p, s);
        assertArrayEquals(new int[] {1, 2, 1}, g.segments);
        assertEquals(1, g.progress);
        assertArrayEquals(new int[] {2}, g.points);
    }

    @Test
    public void exactCountsWhenThePlanCarriesThem() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        p.steps.remove(0);
        p.exerciseSets = new ArrayList<>(Arrays.asList(new WorkoutMirror.ExerciseSets(3, 1), new WorkoutMirror.ExerciseSets(1, 0)));
        WorkoutMirror m = new WorkoutMirror();
        WorkoutMirror.Snapshot s = WorkoutMirrorTest.ready(p, 3, 0, T0);
        s.setsDone = 1;
        m.start(p, s);
        WorkoutProgress g = WorkoutProgress.of(p, m.state());
        assertArrayEquals(new int[] {3, 1}, g.segments);
        assertEquals(1, g.progress);
        assertArrayEquals(new int[] {1, 2}, g.points);

        // a skip here shrinks the exercise, a finish adds to it
        m.press(WorkoutMirror.C_SKIP_SET, null, T0 + 1, WorkoutMirror.SRC_NOTIFICATION); // b1 skipped
        m.press(WorkoutMirror.C_START, null, T0 + 2, WorkoutMirror.SRC_NOTIFICATION);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_NOTIFICATION); // b2 logged
        g = WorkoutProgress.of(p, m.state());
        assertArrayEquals(new int[] {2, 1}, g.segments);
        assertEquals(2, g.progress);
        assertEquals(3, g.max);
        assertArrayEquals(new int[0], g.points); // the cursor is on the curl (one set)
    }

    @Test
    public void exercisesWithNoSetsLeftDisappear() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        p.exerciseSets = new ArrayList<>(Arrays.asList(new WorkoutMirror.ExerciseSets(3, 0), new WorkoutMirror.ExerciseSets(0, 0), new WorkoutMirror.ExerciseSets(1, 0)));
        WorkoutProgress g = WorkoutProgress.of(p, WorkoutMirrorTest.ready(p, 0, 0, T0));
        assertArrayEquals(new int[] {3, 1}, g.segments);
    }

    @Test
    public void mergesNeighboursToTheSegmentLimit() {
        List<Integer> l = new ArrayList<>(Arrays.asList(3, 3, 1, 1, 3, 3, 3, 3, 3, 3, 3, 2));
        WorkoutProgress.mergeToLimit(l);
        assertEquals(WorkoutProgress.MAX_SEGMENTS, l.size());
        assertEquals(Arrays.asList(3, 5, 3, 3, 3, 3, 3, 3, 3, 2), l);
        int sum = 0;
        for (int v : l) sum += v;
        assertEquals(31, sum);
    }

    @Test
    public void atMostFourPointsAroundTheProgress() {
        assertArrayEquals(new int[] {11, 12, 13}, WorkoutProgress.points(10, 4, 10));
        assertArrayEquals(new int[] {11, 12, 13, 14}, WorkoutProgress.points(10, 8, 10));
        assertArrayEquals(new int[] {12, 13, 14, 15}, WorkoutProgress.points(10, 8, 13));
        assertArrayEquals(new int[] {14, 15, 16, 17}, WorkoutProgress.points(10, 8, 18));
        assertArrayEquals(new int[0], WorkoutProgress.points(-1, 8, 0));
        assertArrayEquals(new int[0], WorkoutProgress.points(0, 1, 0));
    }

    @Test
    public void emptyPlan() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.plan(0);
        WorkoutMirror.Snapshot s = new WorkoutMirror.Snapshot();
        s.phase = WorkoutMirror.DONE;
        s.stepIndex = -1;
        WorkoutProgress g = WorkoutProgress.of(p, s);
        assertEquals(0, g.max);
        assertEquals(0, g.segments.length);
    }
}
