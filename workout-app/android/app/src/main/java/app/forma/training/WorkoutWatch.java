package app.forma.training;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Garmin Connect IQ watch protocol v1 (docs/V2-CONTRACTS.md §7), phone side. Plain Java (unit-
 * tested on the JVM). {@link #state} mirrors {@code toWatchState()} in
 * src/features/focus/sessionPlan.ts field for field; {@link #parse} reads what the watch sends.
 * Connect IQ turns a {@code Map<String, Object>} of Integer / String values into a Monkey C
 * Dictionary, and a watch Dictionary arrives as a {@code Map} (numbers as Integer / Long / Float /
 * Double).
 */
final class WorkoutWatch {

    private WorkoutWatch() {}

    static final int PROTOCOL = 1;
    /** {@code k} of a timed set (garmin/source/Protocol.mc {@code K_TIME}). */
    static final String K_TIME = "time";

    // ---- phone → watch -------------------------------------------------------------------------

    /**
     * The 'state' message for the derived snapshot at phone time {@code now}. {@code rv} is the
     * revision the watch echoes back (monotonic on this phone).
     */
    static Map<String, Object> state(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot snap, long now, long rv) {
        if (plan == null || snap == null) return idle(now, rv);
        String l = plan.watchLanguage;
        WorkoutMirror.Step cur = snap.stepIndex >= 0 && snap.stepIndex < plan.steps.size() ? plan.steps.get(snap.stepIndex) : null;
        boolean rest = WorkoutMirror.REST.equals(snap.phase);
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("t", "state");
        m.put("p", PROTOCOL);
        m.put("ts", clampInt(Math.floorDiv(now, 1000L)));
        m.put("ph", snap.phase);
        m.put("ex", cur != null ? cur.exercise.get(l) : "");
        m.put("sn", cur != null ? cur.setNo : 0);
        m.put("sc", cur != null ? cur.setCount : 0);
        m.put("en", cur != null ? cur.exerciseNo : snap.exerciseNo);
        m.put("ec", plan.exerciseCount);
        m.put("w", cur != null ? cur.weightLabel.get(l) : "");
        Integer r = rest ? snap.pendingReps : (snap.pendingReps != null ? snap.pendingReps : (cur != null ? cur.reps : null));
        m.put("r", r != null ? r : 0);
        // A timed set (additive k / d): the cursor set's target before / during it, the logged set's
        // held time in the rest after it. Sent only with its seconds.
        boolean beforeOrDuring = WorkoutMirror.READY.equals(snap.phase) || WorkoutMirror.WORKING.equals(snap.phase);
        Integer secs = rest ? (snap.logged != null ? snap.logged.durationSec : null) : (beforeOrDuring && cur != null ? cur.durationSec : null);
        if (secs != null) {
            m.put("k", K_TIME);
            m.put("d", Math.max(0, secs));
        }
        m.put("el", clampInt(Math.max(0L, Math.floorDiv(now - snap.phaseStartedAt, 1000L))));
        m.put("sd", snap.setsDone);
        m.put("st", snap.setsTotal);
        m.put("wt", clampInt(Math.max(0L, Math.floorDiv(now - plan.startedAt, 1000L))));
        m.put("rv", clampInt(rv));
        if (rest && cur != null) {
            m.put("rl", snap.restEndsAt == null ? 0 : clampInt(Math.round((snap.restEndsAt - now) / 1000.0)));
            m.put("nx", nextLine(cur, l));
        }
        return m;
    }

    /** No active workout. */
    static Map<String, Object> idle(long now, long rv) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("t", "state");
        m.put("p", PROTOCOL);
        m.put("ts", clampInt(Math.floorDiv(now, 1000L)));
        m.put("ph", "idle");
        m.put("ex", "");
        m.put("sn", 0);
        m.put("sc", 0);
        m.put("en", 0);
        m.put("ec", 0);
        m.put("w", "");
        m.put("r", 0);
        m.put("el", 0);
        m.put("sd", 0);
        m.put("st", 0);
        m.put("wt", 0);
        m.put("rv", clampInt(rv));
        return m;
    }

    /**
     * Idle after a native save or a JS stop with a reason (V3-CONTRACTS §10.6): {@code ls} the
     * session that just ended, {@code le} 'save' or 'discard', so the watch saves or discards its
     * recording.
     */
    static Map<String, Object> idle(long now, long rv, String ls, String le) {
        Map<String, Object> m = idle(now, rv);
        if (ls != null && le != null) {
            m.put("ls", ls);
            m.put("le", le);
        }
        return m;
    }

    /** "Bench · 80 kg × 8" / "Plank · 45s" (same text as toWatchState's nx). */
    static String nextLine(WorkoutMirror.Step s, String l) {
        String load = s.weightLabel.get(l);
        String what = s.durationSec != null ? s.durationSec + "s" : (s.reps != null ? String.valueOf(s.reps) : "");
        return (s.exercise.get(l) + " · " + (load.isEmpty() ? "" : load + " × ") + what).trim();
    }

    // ---- watch → phone -------------------------------------------------------------------------

    /** A parsed watch message: type 'cmd' (c, v), 'hello' or 'bye' (the watch app is closing). */
    static final class Message {
        final String type;
        /** Native command name (after watchCommandToNative), or null for hello. */
        final String c;
        final Double v;
        final long rv;
        /** 'rec': the session id and the recording's state (started | saved | discarded | failed). */
        final String sid;
        final String st;

        Message(String type, String c, Double v, long rv) {
            this(type, c, v, rv, null, null);
        }

        Message(String type, String c, Double v, long rv, String sid, String st) {
            this.type = type;
            this.c = c;
            this.v = v;
            this.rv = rv;
            this.sid = sid;
            this.st = st;
        }

        boolean isRec() {
            return "rec".equals(type);
        }

        boolean isHello() {
            return "hello".equals(type);
        }

        boolean isBye() {
            return "bye".equals(type);
        }

        /** Same command, same value, same state revision (duplicate delivery). */
        boolean sameAs(Message o) {
            return o != null && type.equals(o.type) && WorkoutMirror.same(c, o.c) && WorkoutMirror.same(v, o.v) && rv == o.rv;
        }
    }

    /**
     * Parses one Connect IQ message (a Dictionary → Map). Returns null for anything that is not a
     * valid v1 'cmd' / 'hello' / 'bye' / 'rec' (unknown protocol versions are ignored, per contract).
     */
    static Message parse(Object raw) {
        if (!(raw instanceof Map)) return null;
        Map<?, ?> m = (Map<?, ?>) raw;
        Number p = num(m.get("p"));
        if (p == null || p.doubleValue() != PROTOCOL) return null;
        Object t = m.get("t");
        if ("hello".equals(t)) return new Message("hello", null, null, 0);
        if ("bye".equals(t)) return new Message("bye", null, null, 0);
        if ("rec".equals(t)) {
            Object sid = m.get("sid");
            Object st = m.get("st");
            if (!(sid instanceof String) || !(st instanceof String)) return null;
            return new Message("rec", null, null, 0, (String) sid, (String) st);
        }
        if (!"cmd".equals(t)) return null;
        Object c = m.get("c");
        Number v = num(m.get("v"));
        Number rv = num(m.get("rv"));
        long rev = rv != null ? rv.longValue() : 0L;
        if (!(c instanceof String)) return null;
        // watchCommandToNative (src/native/workoutSession.ts)
        switch ((String) c) {
            case "start":
            case "finish":
            case "undo":
            case "end":
                return new Message("cmd", (String) c, null, rev);
            case "skip":
                return new Message("cmd", WorkoutMirror.C_END_REST, null, rev);
            case "reps":
                return v != null ? new Message("cmd", WorkoutMirror.C_REPS, v.doubleValue(), rev) : null;
            default:
                return null;
        }
    }

    private static Number num(Object o) {
        if (!(o instanceof Number)) return null;
        double d = ((Number) o).doubleValue();
        return Double.isNaN(d) || Double.isInfinite(d) ? null : (Number) o;
    }

    private static int clampInt(long v) {
        return (int) Math.max(Integer.MIN_VALUE, Math.min(Integer.MAX_VALUE, v));
    }
}
