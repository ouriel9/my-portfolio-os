package app.forma.training;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The workout progress bar of the notification: one segment per exercise sized by its sets,
 * progress = sets logged, points at the set boundaries of the current exercise. Plain Java
 * (unit-tested). Android 16's Notification.ProgressStyle shows at most 10 segments and 4 points
 * (more segments collapse into one bar), so longer workouts merge neighbouring exercises.
 *
 * <p>Exact when JS sends {@code plan.exerciseSets} (per exercise: not-skipped sets / logged);
 * otherwise the sets already logged form the first segment and the remaining steps are grouped
 * per exercise.
 */
final class WorkoutProgress {

    static final int MAX_SEGMENTS = 10;
    static final int MAX_POINTS = 4;

    /** Segment lengths (each ≥ 1), at most {@link #MAX_SEGMENTS}. */
    final int[] segments;
    /** Positions (0 < p < max), at most {@link #MAX_POINTS}. */
    final int[] points;
    final int progress;
    final int max;

    private WorkoutProgress(int[] segments, int[] points, int progress, int max) {
        this.segments = segments;
        this.points = points;
        this.progress = progress;
        this.max = max;
    }

    static WorkoutProgress of(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot s) {
        List<Integer> lengths = new ArrayList<>();
        int currentStart = -1;
        int currentLen = 0;
        int progress;
        WorkoutMirror.Step cursor = s.stepIndex >= 0 && s.stepIndex < plan.steps.size() ? plan.steps.get(s.stepIndex) : null;
        int curEx = cursor != null ? cursor.exerciseIndex : -1;

        if (plan.exerciseSets != null && !plan.exerciseSets.isEmpty()) {
            int n = plan.exerciseSets.size();
            int[] total = new int[n];
            int[] done = new int[n];
            for (int e = 0; e < n; e++) {
                total[e] = plan.exerciseSets.get(e).total;
                done[e] = plan.exerciseSets.get(e).done;
            }
            for (int k = 0; k < plan.steps.size(); k++) {
                int e = plan.steps.get(k).exerciseIndex;
                if (e < 0 || e >= n) continue;
                if (s.skipped.contains(k)) total[e] = Math.max(done[e], total[e] - 1);
                if (s.done.contains(k)) done[e] = Math.min(total[e], done[e] + 1);
            }
            int offset = 0;
            progress = 0;
            for (int e = 0; e < n; e++) {
                if (total[e] <= 0) continue;
                if (e == curEx) {
                    currentStart = offset;
                    currentLen = total[e];
                }
                lengths.add(total[e]);
                offset += total[e];
                progress += done[e];
            }
        } else {
            int base = Math.max(0, s.setsDone - s.done.size());
            if (base > 0) lengths.add(base);
            int offset = base;
            Map<Integer, Integer> perExercise = new LinkedHashMap<>();
            for (int k = 0; k < plan.steps.size(); k++) {
                if (s.skipped.contains(k)) continue;
                int e = plan.steps.get(k).exerciseIndex;
                Integer had = perExercise.get(e);
                perExercise.put(e, had == null ? 1 : had + 1);
            }
            for (Map.Entry<Integer, Integer> en : perExercise.entrySet()) {
                if (en.getKey() == curEx) {
                    currentStart = offset;
                    currentLen = en.getValue();
                }
                lengths.add(en.getValue());
                offset += en.getValue();
            }
            progress = s.setsDone;
        }

        int max = 0;
        for (int l : lengths) max += l;
        if (max <= 0) return new WorkoutProgress(new int[0], new int[0], 0, 0);
        progress = Math.max(0, Math.min(progress, max));

        mergeToLimit(lengths);
        int[] seg = new int[lengths.size()];
        for (int k = 0; k < seg.length; k++) seg[k] = lengths.get(k);
        return new WorkoutProgress(seg, points(currentStart, currentLen, progress), progress, max);
    }

    /** Merges the adjacent pair with the smallest sum until the platform limit is met. */
    static void mergeToLimit(List<Integer> lengths) {
        while (lengths.size() > MAX_SEGMENTS) {
            int best = 0;
            int bestSum = Integer.MAX_VALUE;
            for (int k = 0; k + 1 < lengths.size(); k++) {
                int sum = lengths.get(k) + lengths.get(k + 1);
                if (sum < bestSum) {
                    bestSum = sum;
                    best = k;
                }
            }
            lengths.set(best, bestSum);
            lengths.remove(best + 1);
        }
    }

    /** Set boundaries inside the current exercise; with more than four, the four nearest the progress. */
    static int[] points(int start, int len, int progress) {
        if (start < 0 || len < 2) return new int[0];
        int count = len - 1;
        int first = 1;
        if (count > MAX_POINTS) {
            int at = progress - start; // boundary index nearest the progress
            first = Math.max(1, Math.min(at - MAX_POINTS / 2 + 1, len - MAX_POINTS));
            count = MAX_POINTS;
        }
        int[] out = new int[count];
        for (int k = 0; k < count; k++) out[k] = start + first + k;
        return out;
    }
}
