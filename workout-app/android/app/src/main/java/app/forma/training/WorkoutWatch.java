package app.forma.training;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Garmin Connect IQ watch protocol v1 (docs/V2-CONTRACTS.md §7), phone side. Plain Java (unit-
 * tested on the JVM). {@link #state} mirrors {@code toWatchState()} in
 * src/features/focus/sessionPlan.ts field for field; {@link #parse} reads what the watch sends.
 * Connect IQ turns a {@code Map<String, Object>} of Integer / String values (and the Double
 * {@code wkg}) into a Monkey C Dictionary, and a watch Dictionary arrives as a {@code Map} (numbers
 * as Integer / Long / Float / Double, an Array as a {@code List}).
 *
 * <p>v3 keys (docs/V3-CONTRACTS.md §11.4 and "Garmin 2b"): the one-tap map of V3-WORKOUT-UX §2.8
 * ({@code ot mm pr nr gn sk}), the session keys of V3-SPEC §5.2 ({@code sid rec hs ak wkg}, and
 * {@code hg hn} through {@link #withAck}), the idle {@code ls le}; the watch's {@code log},
 * {@code nreps}, {@code hr} and {@code rec}.
 *
 * <p>Sync v4 (D38, the sync design §5): {@link #state} adds {@code cy ps re pu nd nn};
 * GarminLink adds {@code tp aw aq ad tw tr} at send and strips {@link #V4_KEYS} for a device below
 * {@link #SYNC_LEVEL}; {@link #parse} reads {@code ws t0 sid cs}.
 */
final class WorkoutWatch {

    private WorkoutWatch() {}

    static final int PROTOCOL = 1;
    /** {@code k} of a timed set (garmin/source/Protocol.mc {@code K_TIME}). */
    static final String K_TIME = "time";
    /** {@code mm}: the station memo on the watch, cut at a word boundary (V3-WORKOUT-UX §2.8). */
    static final int MEMO_MAX = 24;
    /** {@code ak} absent means this (V3-SPEC §5.2). */
    static final String KIND_STRENGTH = "strength";
    /** At most this many samples in one {@code hr} batch (V3-SPEC §5.3). */
    static final int HR_MAX = 120;

    /** D38: the watch app level of sync v4 ({@code av} in hello; any message with {@code ws} counts as at least this). */
    static final int SYNC_LEVEL = 4;
    /**
     * D38: the state keys only a device at level ≥ {@link #SYNC_LEVEL} receives (WATCH_V4_KEYS in
     * src/native/workoutSession.ts). {@code nd} is not here: auto pace sends it to every watch; in
     * manual pace it is v4 only, so {@link #stripV4} drops it when the state has no {@code au}.
     */
    static final List<String> V4_KEYS = Collections.unmodifiableList(Arrays.asList("cy", "aw", "aq", "ad", "tp", "tw", "tr", "ps", "re", "pu", "nn"));
    /** The keys of {@code nn}, in this order (PREVIEW_KEYS in sessionPlan.ts). */
    static final List<String> PREVIEW_KEYS = Collections.unmodifiableList(Arrays.asList("sk", "ex", "sn", "sc", "en", "w", "nr", "nx", "mm", "rl", "nd"));

    // ---- phone → watch -------------------------------------------------------------------------

    /**
     * The 'state' message for the derived snapshot at phone time {@code now}. {@code rv} is the
     * revision the watch echoes back (monotonic on this phone).
     */
    static Map<String, Object> state(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot snap, long now, long rv) {
        return state(plan, snap, now, rv, true);
    }

    /** {@code preview}: with {@code nn} (the preview's own state is built without one). */
    private static Map<String, Object> state(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot snap, long now, long rv, boolean preview) {
        if (plan == null || snap == null) return idle(now, rv);
        String l = plan.watchLanguage;
        WorkoutMirror.Step cur = snap.stepIndex >= 0 && snap.stepIndex < plan.steps.size() ? plan.steps.get(snap.stepIndex) : null;
        boolean rest = WorkoutMirror.REST.equals(snap.phase);
        // Stretch auto pace: a paused hold or countdown is frozen at the pause (pz, V3-CONTRACTS §14.3).
        boolean auto = cur != null && !WorkoutMirror.DONE.equals(snap.phase) && WorkoutMirror.auto(snap, cur);
        Anchors a = new Anchors(plan.startedAt, snap.phaseStartedAt, snap.restEndsAt, snap.pausedAt, auto);
        Map<String, Object> m = new Anchored(a);
        m.put("t", "state");
        m.put("p", PROTOCOL);
        m.put("ts", tsAt(now));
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
        m.put("el", elAt(a, now));
        m.put("sd", snap.setsDone);
        m.put("st", snap.setsTotal);
        m.put("wt", wtAt(a, now));
        m.put("rv", clampInt(rv));
        if (rest && cur != null) {
            m.put("rl", rlAt(a, now));
            m.put("nx", nextLine(cur, l));
        }
        // v3 (V3-WORKOUT-UX §2.8, toWatchState): the one-tap map and its keys. Still p: 1; a v2
        // watch ignores them.
        m.put("ot", 1);
        if (cur != null && !WorkoutMirror.DONE.equals(snap.phase)) m.put("sk", stepKey(cur));
        WorkoutLiveView lv = cur != null ? WorkoutLiveView.of(plan, snap, now) : null;
        if (rest && cur != null) {
            if (lv.go != null && lv.go.reps != null) m.put("nr", lv.go.reps);
            if (snap.logged != null) m.put("gn", snap.logged.setNo);
            if (snap.logged != null && snap.logged.pr) m.put("pr", 1);
        }
        if (cur != null && cur.memo != null && !cur.memo.isEmpty()) {
            boolean show = (WorkoutLiveView.REST.equals(lv.state) && lv.nextExercise) || (WorkoutLiveView.GO.equals(lv.state) && lv.intro);
            if (show) m.put("mm", cutAtWord(cur.memo, MEMO_MAX));
        }
        // Garmin phase 2b (V3-SPEC §5.2): sid tells the watch the phone speaks v3.
        putSession(m, plan);
        Double kg = loadKg(snap, cur);
        if (kg != null) m.put("wkg", kg);
        if (auto) putAuto(m, plan, snap, cur, l);
        putSyncV4(m, plan, snap, cur, auto, now, rv, preview);
        return m;
    }

    /**
     * D38, sync v4 (design §5.3, putSyncV4 in sessionPlan.ts): {@code cy} always; with a cursor and
     * not DONE, {@code ps} the phase start and {@code re} the rest end in session ms (epoch −
     * plan.startedAt); at auto pace {@code pu} the pause; in manual pace {@code nd} the cursor set's
     * seconds in READY / REST when it is timed, and {@code nn} the preview of the REST after the
     * cursor set is done ({@link #nextPreview}).
     */
    private static void putSyncV4(Map<String, Object> m, WorkoutMirror.Plan plan, WorkoutMirror.Snapshot snap, WorkoutMirror.Step cur, boolean auto, long now, long rv, boolean preview) {
        m.put("cy", 1);
        if (cur == null || WorkoutMirror.DONE.equals(snap.phase)) return;
        m.put("ps", clampInt(snap.phaseStartedAt - plan.startedAt));
        if (WorkoutMirror.REST.equals(snap.phase) && snap.restEndsAt != null) m.put("re", clampInt(snap.restEndsAt - plan.startedAt));
        if (auto) {
            if (snap.pausedAt != null) m.put("pu", clampInt(snap.pausedAt - plan.startedAt));
            return;
        }
        boolean beforeSet = WorkoutMirror.READY.equals(snap.phase) || WorkoutMirror.REST.equals(snap.phase);
        if (beforeSet && cur.durationSec != null) m.put("nd", Math.max(0, cur.durationSec));
        if (!preview) return;
        Map<String, Object> nn = nextPreview(plan, snap, now, rv);
        if (nn != null) m.put("nn", nn);
    }

    /**
     * {@code nn} (design §5.3): the mirror's own start and finish on a copy
     * ({@link WorkoutMirror#afterDone}), then the keys {@link #PREVIEW_KEYS} of that state, with
     * {@code rl} the rest after the set in seconds; {@code {ph: "done"}} when that set ends the
     * workout; null when there is nothing to preview (DONE).
     */
    static Map<String, Object> nextPreview(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot snap, long now, long rv) {
        WorkoutMirror.Snapshot after = WorkoutMirror.afterDone(plan, snap, now);
        if (after == null) return null;
        Map<String, Object> out = new LinkedHashMap<>();
        if (WorkoutMirror.DONE.equals(after.phase)) {
            out.put("ph", WorkoutMirror.DONE);
            return out;
        }
        Map<String, Object> st = state(plan, after, now, rv, false);
        for (String k : PREVIEW_KEYS) {
            Object v = "rl".equals(k) ? (Object) clampInt(Math.max(0L, Math.round(((after.restEndsAt != null ? after.restEndsAt : now) - now) / 1000.0))) : st.get(k);
            if (v != null) out.put(k, v);
        }
        return out;
    }

    /**
     * What a watch below {@link #SYNC_LEVEL} receives (stripWatchV4): {@code m} without
     * {@link #V4_KEYS}, and without {@code nd} unless the state is at auto pace ({@code au}).
     * Changes {@code m} in place.
     */
    static Map<String, Object> stripV4(Map<String, Object> m) {
        if (m == null) return null;
        for (String k : V4_KEYS) m.remove(k);
        if (!Integer.valueOf(1).equals(m.get("au"))) m.remove("nd");
        return m;
    }

    // ---- times, stamped when the message is sent ------------------------------------------------

    /**
     * What the clock keys of a state ({@code ts el rl wt}) are counted from. A state can wait
     * before it goes out (a message in flight, a retry), so GarminLink recomputes those keys with
     * {@link #stamp} at the moment it sends, by the same rules {@link #state} uses.
     */
    static final class Anchors {
        final long startedAt;
        final long phaseStartedAt;
        final Long restEndsAt;
        final Long pausedAt;
        /** Auto pace: a pause freezes {@code el} and {@code rl} at {@code pausedAt}. */
        final boolean auto;

        Anchors(long startedAt, long phaseStartedAt, Long restEndsAt, Long pausedAt, boolean auto) {
            this.startedAt = startedAt;
            this.phaseStartedAt = phaseStartedAt;
            this.restEndsAt = restEndsAt;
            this.pausedAt = pausedAt;
            this.auto = auto;
        }

        /** The anchors as text, for GarminLink's content key: a moved anchor (a rest +30 s) is a change. */
        String key() {
            return startedAt + "/" + phaseStartedAt + "/" + restEndsAt + "/" + pausedAt + "/" + auto;
        }
    }

    /**
     * A state message that carries its {@link Anchors} next to its keys (never sent: Connect IQ
     * gets a plain copy, GarminLink's outgoing).
     */
    static final class Anchored extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        final transient Anchors anchors;
        /** The watch acks per device when this state was built (WorkoutSession pins them; see WatchSync.asBuilt). */
        transient volatile Map<Long, WatchSync.Ack> acks;

        Anchored(Anchors anchors) {
            this.anchors = anchors;
        }
    }

    /** Pins to {@code m} (a state from {@link #state}) the watch acks of the moment it was built. */
    static void pinAcks(Map<?, ?> m, Map<Long, WatchSync.Ack> acks) {
        if (m instanceof Anchored) ((Anchored) m).acks = acks;
    }

    /** The ack of device {@code deviceId} pinned to {@code m} ({@link #pinAcks}), or null. */
    static WatchSync.Ack pinnedAck(Map<?, ?> m, long deviceId) {
        Map<Long, WatchSync.Ack> a = m instanceof Anchored ? ((Anchored) m).acks : null;
        return a != null ? a.get(deviceId) : null;
    }

    /** The anchors {@link #state} put next to {@code m}; null for an idle state or any other map. */
    static Anchors anchorsOf(Map<?, ?> m) {
        return m instanceof Anchored ? ((Anchored) m).anchors : null;
    }

    /**
     * Recomputes {@code ts el rl wt} of {@code m} for phone time {@code now}, with the rules of
     * {@link #state}; only the keys {@code m} has. Without anchors (an idle state) only {@code ts}.
     */
    static void stamp(Map<String, Object> m, Anchors a, long now) {
        if (m == null) return;
        if (m.containsKey("ts")) m.put("ts", tsAt(now));
        if (a == null) return;
        if (m.containsKey("el")) m.put("el", elAt(a, now));
        if (m.containsKey("wt")) m.put("wt", wtAt(a, now));
        if (m.containsKey("rl")) m.put("rl", rlAt(a, now));
    }

    private static int tsAt(long now) {
        return clampInt(Math.floorDiv(now, 1000L));
    }

    /** The time the counters stand at: {@code now}, or the pause of a paused auto-pace step. */
    private static long countAt(Anchors a, long now) {
        return a.auto && a.pausedAt != null ? Math.min(now, a.pausedAt) : now;
    }

    private static int elAt(Anchors a, long now) {
        return clampInt(Math.max(0L, Math.floorDiv(countAt(a, now) - a.phaseStartedAt, 1000L)));
    }

    private static int wtAt(Anchors a, long now) {
        return clampInt(Math.max(0L, Math.floorDiv(now - a.startedAt, 1000L)));
    }

    private static int rlAt(Anchors a, long now) {
        return a.restEndsAt == null ? 0 : clampInt(Math.round((a.restEndsAt - countAt(a, now)) / 1000.0));
    }

    /**
     * Stretch auto pace (V3-SPEC §5.2, V3-CONTRACTS §14.3): {@code au}, the side {@code lr}, the PNF
     * cues {@code cu}, {@code pz} while paused, {@code sw} for a side switch, and what the watch
     * needs to roll over one boundary on its own: in a hold the target {@code d}, the countdown
     * after it {@code nrs}, the next hold's line {@code nx} and side {@code nlr}; in a countdown
     * the next hold's target {@code nd}.
     */
    private static void putAuto(Map<String, Object> m, WorkoutMirror.Plan plan, WorkoutMirror.Snapshot snap, WorkoutMirror.Step cur, String l) {
        m.put("au", 1);
        String lr = sideKey(cur.side);
        if (lr != null) m.put("lr", lr);
        if (cur.cueAt != null && cur.cueAt.length > 0) {
            List<Integer> cu = new ArrayList<>(cur.cueAt.length);
            for (int c : cur.cueAt) cu.add(c);
            m.put("cu", cu);
        }
        if (snap.pausedAt != null) m.put("pz", 1);
        if (WorkoutMirror.REST.equals(snap.phase)) {
            // the countdown before cur: a side switch when the hold just logged is the same item
            if (snap.logged != null && snap.logged.exerciseIndex == cur.exerciseIndex) m.put("sw", 1);
            Integer target = cur.durationSec;
            if (target != null) m.put("nd", Math.max(0, target));
            return;
        }
        if (WorkoutMirror.WORKING.equals(snap.phase) || WorkoutMirror.READY.equals(snap.phase)) {
            Integer target = WorkoutMirror.holdTarget(snap, cur);
            if (target != null) {
                m.put("k", K_TIME);
                m.put("d", Math.max(0, target));
            }
            int i = snap.stepIndex;
            int j = nextOpen(plan, snap, i);
            if (j < 0) return; // the last hold: DONE follows
            WorkoutMirror.Step next = plan.steps.get(j);
            m.put("nx", nextLine(next, l));
            String nlr = sideKey(next.side);
            if (nlr != null) m.put("nlr", nlr);
            if (next.exerciseIndex == cur.exerciseIndex) m.put("sw", 1);
            m.put("nrs", restAfter(plan, i, j));
        }
    }

    /** 'l' / 'r' for a step's side, null for none. */
    static String sideKey(String side) {
        if ("left".equals(side)) return "l";
        if ("right".equals(side)) return "r";
        return null;
    }

    /** The first open step after i (not logged or skipped in this derived state), or -1. */
    private static int nextOpen(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot s, int i) {
        for (int j = i + 1; j < plan.steps.size(); j++) if (!s.closed(j)) return j;
        return -1;
    }

    /** The countdown between steps i and j, as WorkoutMirror#restBetween counts it. */
    private static int restAfter(WorkoutMirror.Plan plan, int i, int j) {
        if ("drop".equals(plan.steps.get(j).kind)) return 0;
        int r = 0;
        for (int k = i; k < j; k++) r = Math.max(r, plan.steps.get(k).restAfterSec);
        return Math.max(0, r);
    }

    /** sid, rec, hs, ak of a non-idle state (V3-SPEC §5.2). */
    private static void putSession(Map<String, Object> m, WorkoutMirror.Plan plan) {
        if (plan.sessionId == null || plan.sessionId.isEmpty()) return;
        m.put("sid", plan.sessionId);
        if (plan.garminRecord) m.put("rec", 1);
        if (!plan.watchHeartRate) m.put("hs", 0);
        if (plan.activityKind != null && !plan.activityKind.isEmpty() && !KIND_STRENGTH.equals(plan.activityKind)) m.put("ak", plan.activityKind);
    }

    /**
     * {@code wkg}: the load in kg of the set {@code r} describes, for the watch's lap field. In a
     * rest that is the logged set; before and during a set, the pending (else planned) load of the
     * cursor set. Null for bodyweight, an assisted (negative) load and in DONE. A Double: Connect IQ
     * delivers it as a Monkey C Double.
     */
    static Double loadKg(WorkoutMirror.Snapshot snap, WorkoutMirror.Step cur) {
        if (snap == null) return null;
        Double kg;
        if (WorkoutMirror.REST.equals(snap.phase)) kg = snap.logged != null ? snap.logged.weightKg : null;
        else if (WorkoutMirror.READY.equals(snap.phase) || WorkoutMirror.WORKING.equals(snap.phase)) kg = snap.pendingWeightKg != null ? snap.pendingWeightKg : (cur != null ? cur.weightKg : null);
        else kg = null;
        if (kg == null || kg.isNaN() || kg.isInfinite() || kg <= 0.0) return null;
        return Math.round(kg * 100.0) / 100.0;
    }

    /** {@code sk}: exerciseIndex × 100 + setIndex (stepKey in src/native/workoutSession.ts). */
    static int stepKey(WorkoutMirror.Step s) {
        return s.exerciseIndex * 100 + s.setIndex;
    }

    /** The set id {@code sk} names in the plan the phone holds, or null (setIdForStepKey in workoutSession.ts). */
    static String setIdForStepKey(WorkoutMirror.Plan plan, Integer sk) {
        if (plan == null || sk == null || sk < 0) return null;
        for (WorkoutMirror.Step s : plan.steps) if (stepKey(s) == sk) return s.setId;
        return null;
    }

    /** cutAtWord (src/features/focus/sessionPlan.ts): at most {@code max} characters, cut at the last space, no trailing separator. */
    static String cutAtWord(String text, int max) {
        String t = text == null ? "" : text.trim();
        if (t.length() <= max) return t;
        String head = t.substring(0, max + 1);
        int sp = head.lastIndexOf(' ');
        String cut = sp > 0 ? head.substring(0, sp) : t.substring(0, max);
        return cut.replaceAll("[\\s·,;:\u2013\u2014-]+$", "");
    }

    /** No active workout. */
    static Map<String, Object> idle(long now, long rv) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("t", "state");
        m.put("p", PROTOCOL);
        m.put("ts", tsAt(now));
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

    /**
     * Idle while the session steps back for the rest timer (WorkoutSession.yieldToRestTimer): the
     * workout goes on, so {@code sid} tells the watch to keep its recording (Garmin 2b; an idle
     * without {@code sid} or {@code ls} saves it, V3-SPEC §7.1).
     */
    static Map<String, Object> idleSuspended(long now, long rv, String sid) {
        Map<String, Object> m = idle(now, rv);
        if (sid != null && !sid.isEmpty()) m.put("sid", sid);
        return m;
    }

    /**
     * The heart-rate ack (V3-SPEC §7.3): segment {@code hg} of the state's session is stored up to
     * offset {@code hn}. Rides on a state the phone sends anyway.
     */
    static Map<String, Object> withAck(Map<String, Object> state, int hg, int hn) {
        Map<String, Object> m = new LinkedHashMap<>(state);
        if (hg >= 1 && hn >= 0) {
            m.put("hg", hg);
            m.put("hn", hn);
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

    /**
     * A parsed watch message: type 'cmd' (c, v, sk), 'hello', 'bye' (the watch app is closing),
     * 'rec' (the recording changed) or 'hr' (a heart-rate batch).
     */
    static final class Message {
        final String type;
        /** Native command name (after watchCommandToNative), or null for hello. */
        final String c;
        final Double v;
        final long rv;
        /** 'rec' and 'hr': the session id. 'rec': the recording's state (started | saved | discarded | failed). */
        final String sid;
        final String st;
        /** v3 'log' / 'nreps': the step key of the set the press is about (null for the v2 commands). */
        final Integer sk;
        /** 'hello' from a v3 watch app: its protocol feature level ({@code av}); null from a v2 one. */
        Integer av;
        /** 'hold': the phase the +10 s was meant for ('w' hold, 'r' countdown); null from an older watch app. */
        String ph;
        /** 'hr' only. */
        Hr hr;
        /** 'rec' only. */
        Rec rec;
        /** D38: the watch run id ({@code ws}) on any message type; null from a watch below level 4. */
        Long ws;
        /** D38: the watch's {@code System.getTimer()} at transmit ({@code t0}); null when absent. */
        Long t0;
        /**
         * D38: a sync v4 command batch ({@code cs}, with {@code ws}): the entries with a valid
         * {@code q}, as sent (any order, repeats kept); null for any other message. {@link #sid}
         * is the session the presses were made on ("" when absent).
         */
        List<Entry> cs;

        Message(String type, String c, Double v, long rv) {
            this(type, c, v, rv, null, null, null);
        }

        Message(String type, String c, Double v, long rv, String sid, String st) {
            this(type, c, v, rv, sid, st, null);
        }

        Message(String type, String c, Double v, long rv, String sid, String st, Integer sk) {
            this.type = type;
            this.c = c;
            this.v = v;
            this.rv = rv;
            this.sid = sid;
            this.st = st;
            this.sk = sk;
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

        boolean isHr() {
            return "hr".equals(type);
        }

        boolean isCmd() {
            return "cmd".equals(type);
        }

        /** D38: a sync v4 batch ({@code cs}). */
        boolean isBatch() {
            return cs != null;
        }

        /** Same command, same value, same set, same state revision (duplicate delivery). */
        boolean sameAs(Message o) {
            return o != null && type.equals(o.type) && WorkoutMirror.same(c, o.c) && WorkoutMirror.same(v, o.v) && WorkoutMirror.same(sk, o.sk) && WorkoutMirror.same(ph, o.ph) && rv == o.rv;
        }
    }

    /** The {@code c} of a {@code cs} entry (WATCH_ENTRY_NAMES in src/native/workoutSession.ts). */
    static final List<String> ENTRY_NAMES = Collections.unmodifiableList(Arrays.asList("start", "log", "reps", "nreps", "skip", "undo", "pause", "resume", "hold", "ae", "as", "finish"));

    /**
     * One press of a {@code cs} list, {@code [q, c, sk, v, pt, x, pl]} (WatchEntry in
     * src/native/workoutSession.ts): q its sequence in the run; c the command; sk the step key the
     * watch showed (-1: the cursor); v the value; pt the press time in phone session ms (-1: the
     * watch had no clock); x 'l' / 's' for an undo, 'w' / 'r' for a hold; pl the watch's timer at
     * the press. An entry with a valid q that is otherwise malformed is kept with {@code valid}
     * false: rejected, still counted in the ack (isWatchEntry).
     */
    static final class Entry {
        final long q;
        final boolean valid;
        final String c;
        final long sk;
        final double v;
        final long pt;
        final String x;
        final long pl;

        Entry(long q, boolean valid, String c, long sk, double v, long pt, String x, long pl) {
            this.q = q;
            this.valid = valid;
            this.c = c;
            this.sk = sk;
            this.v = v;
            this.pt = pt;
            this.x = x;
            this.pl = pl;
        }

        static Entry invalid(long q) {
            return new Entry(q, false, null, -1L, 0.0, -1L, "", 0L);
        }
    }

    /** {@code {t:'hr'}} (V3-SPEC §5.3): samples at offsets o, o+1, … seconds of segment g. */
    static final class Hr {
        final String sid;
        final int g;
        final int o;
        /** bpm, 0 = no reading. */
        final int[] h;
        /** ms since the segment started, when the watch sent it. */
        final long e;
        final Integer kc;
        final Integer dm;

        Hr(String sid, int g, int o, int[] h, long e, Integer kc, Integer dm) {
            this.sid = sid;
            this.g = g;
            this.o = o;
            this.h = h;
            this.e = e;
            this.kc = kc;
            this.dm = dm;
        }
    }

    /** {@code {t:'rec'}} (V3-SPEC §5.3). The summary fields come with 'saved'. */
    static final class Rec {
        String sid;
        int g;
        String st;
        Integer sp;
        Integer ss;
        int[] z;
        boolean partial;
        String err;
        Long dur;
        Integer kc;
        Integer ha;
        Integer hm;
        Integer laps;
    }

    /**
     * Parses one Connect IQ message (a Dictionary → Map). Returns null for anything that is not a
     * valid v1 'cmd' / 'hello' / 'bye' / 'rec' / 'hr' (unknown protocol versions are ignored, per contract).
     */
    static Message parse(Object raw) {
        if (!(raw instanceof Map)) return null;
        Map<?, ?> m = (Map<?, ?>) raw;
        Number p = num(m.get("p"));
        if (p == null || p.doubleValue() != PROTOCOL) return null;
        Message out = parseTyped(m);
        if (out != null) {
            // D38: the run id and the transmit time ride on any message of a level-4 watch app
            out.ws = whole(m.get("ws"));
            out.t0 = whole(m.get("t0"));
        }
        return out;
    }

    private static Message parseTyped(Map<?, ?> m) {
        Object t = m.get("t");
        if ("hello".equals(t)) {
            Message h = new Message("hello", null, null, 0);
            h.av = intOrNull(m.get("av"));
            return h;
        }
        if ("bye".equals(t)) return new Message("bye", null, null, 0);
        if ("rec".equals(t)) return parseRec(m);
        if ("hr".equals(t)) return parseHr(m);
        if (!"cmd".equals(t)) return null;
        Object c = m.get("c");
        Number v = num(m.get("v"));
        Number rv = num(m.get("rv"));
        long rev = rv != null ? rv.longValue() : 0L;
        if (m.containsKey("cs") && whole(m.get("ws")) != null) return parseBatch(m, rev);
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
            case "log": {
                // v3 START (§2.8): LOG of the set sk names; the phone maps sk to the set id
                Integer sk = stepKeyOf(m.get("sk"));
                return sk != null ? new Message("cmd", WorkoutMirror.C_LOG, null, rev, null, null, sk) : null;
            }
            case "pause":
                return new Message("cmd", WorkoutMirror.C_PAUSE, null, rev);
            case "resume":
                return new Message("cmd", WorkoutMirror.C_RESUME, null, rev);
            case "hold": {
                // auto pace UP (V3-SPEC §5.4): the new total in seconds for the set sk names (absolute, X16)
                Integer sk = stepKeyOf(m.get("sk"));
                if (sk == null || v == null || v.doubleValue() < 1) return null;
                Message hold = new Message("cmd", WorkoutMirror.C_SET_HOLD, (double) Math.round(v.doubleValue()), rev, null, null, sk);
                // the phase it was pressed in (V3-CONTRACTS §14.3); anything else reads as absent
                Object ph = m.get("ph");
                if (WorkoutMirror.PH_HOLD.equals(ph) || WorkoutMirror.PH_COUNTDOWN.equals(ph)) hold.ph = (String) ph;
                return hold;
            }
            case "ae":
            case "as": {
                // auto pace edges: the sk the watch counted down (in sk, or in v as §5.4's table has it)
                Integer sk = stepKeyOf(m.get("sk"));
                if (sk == null) sk = stepKeyOf(m.get("v"));
                if (sk == null) return null;
                return new Message("cmd", "ae".equals(c) ? WorkoutMirror.C_AUTO_END : WorkoutMirror.C_AUTO_START, null, rev, null, null, sk);
            }
            case "nreps": {
                // v3 UP / DOWN in GO: the GO target's absolute reps → SET_NEXT {reps}
                Integer sk = stepKeyOf(m.get("sk"));
                if (sk == null || v == null || v.doubleValue() < 0) return null;
                return new Message("cmd", WorkoutMirror.C_NEXT, (double) Math.round(v.doubleValue()), rev, null, null, sk);
            }
            default:
                return null;
        }
    }

    /**
     * D38: {@code {t:'cmd', p:1, ws, t0, rv, sid, cs}}. Tolerant: an element without a valid q is
     * dropped (resolveWatchBatch's qOf), one with a valid q but malformed otherwise is kept as
     * invalid; a {@code cs} that is not an array reads as empty (the batch is still answered).
     */
    private static Message parseBatch(Map<?, ?> m, long rev) {
        Object sid = m.get("sid");
        Message out = new Message("cmd", null, null, rev, sid instanceof String ? (String) sid : "", null);
        List<Entry> cs = new ArrayList<>();
        Object[] list = array(m.get("cs"));
        if (list != null) {
            for (Object raw : list) {
                Entry e = entry(raw);
                if (e != null) cs.add(e);
            }
        }
        out.cs = cs;
        return out;
    }

    /** One {@code cs} element (isWatchEntry), or null when it has no valid q. */
    static Entry entry(Object raw) {
        Object[] e = array(raw);
        if (e == null || e.length == 0) return null;
        Long q = whole(e[0]);
        if (q == null || q < 1) return null;
        if (e.length < 7) return Entry.invalid(q);
        Long sk = whole(e[2]);
        Number v = num(e[3]);
        Long pt = whole(e[4]);
        Long pl = whole(e[6]);
        boolean ok = e[1] instanceof String && ENTRY_NAMES.contains(e[1]) && sk != null && sk >= -1 && v != null && pt != null && e[5] instanceof String && pl != null;
        if (!ok) return Entry.invalid(q);
        return new Entry(q, true, (String) e[1], sk, v.doubleValue(), pt, (String) e[5], pl);
    }

    /** A Monkey C Array as a Java array (a List or an Object[]), else null. */
    private static Object[] array(Object o) {
        if (o instanceof List) return ((List<?>) o).toArray();
        if (o instanceof Object[]) return (Object[]) o;
        return null;
    }

    /** A whole number (Number.isInteger in JS), or null. */
    static Long whole(Object o) {
        Number n = num(o);
        if (n == null) return null;
        if (n instanceof Integer || n instanceof Long || n instanceof Short || n instanceof Byte) return n.longValue();
        double d = n.doubleValue();
        if (d != Math.rint(d) || Math.abs(d) > 9.007199254740991E15) return null;
        return (long) d;
    }

    private static Message parseRec(Map<?, ?> m) {
        Object sid = m.get("sid");
        Object st = m.get("st");
        if (!(sid instanceof String) || !(st instanceof String)) return null;
        Message out = new Message("rec", null, null, 0, (String) sid, (String) st);
        Rec r = new Rec();
        r.sid = (String) sid;
        r.st = (String) st;
        Integer g = intOrNull(m.get("g"));
        r.g = g != null && g >= 1 ? g : 1;
        r.sp = intOrNull(m.get("sp"));
        r.ss = intOrNull(m.get("ss"));
        r.z = ints(m.get("z"), 6);
        if (r.z != null && r.z.length != 6) r.z = null;
        Object partial = m.get("partial");
        r.partial = Boolean.TRUE.equals(partial) || (partial instanceof Number && ((Number) partial).intValue() != 0);
        Object err = m.get("err");
        r.err = err instanceof String ? (String) err : (err instanceof Number ? String.valueOf(((Number) err).longValue()) : null);
        Number dur = num(m.get("dur"));
        r.dur = dur != null && dur.doubleValue() >= 0 ? dur.longValue() : null;
        r.kc = nonNegative(intOrNull(m.get("kc")));
        r.ha = nonNegative(intOrNull(m.get("ha")));
        r.hm = nonNegative(intOrNull(m.get("hm")));
        r.laps = nonNegative(intOrNull(m.get("laps")));
        out.rec = r;
        return out;
    }

    private static Message parseHr(Map<?, ?> m) {
        Object sid = m.get("sid");
        Integer g = intOrNull(m.get("g"));
        Integer o = intOrNull(m.get("o"));
        Number e = num(m.get("e"));
        int[] h = ints(m.get("h"), HR_MAX);
        if (!(sid instanceof String) || ((String) sid).isEmpty() || g == null || g < 1 || o == null || o < 0 || e == null || e.doubleValue() < 0 || h == null) return null;
        for (int k = 0; k < h.length; k++) if (h[k] < 0 || h[k] > 255) h[k] = 0;
        Message out = new Message("hr", null, null, 0, (String) sid, null);
        out.hr = new Hr((String) sid, g, o, h, e.longValue(), nonNegative(intOrNull(m.get("kc"))), nonNegative(intOrNull(m.get("dm"))));
        return out;
    }

    /** A step key: a whole number ≥ 0 (setIdForStepKey drops anything else). */
    private static Integer stepKeyOf(Object o) {
        Number n = num(o);
        if (n == null) return null;
        double d = n.doubleValue();
        if (d < 0 || d != Math.rint(d) || d > Integer.MAX_VALUE) return null;
        return (int) d;
    }

    private static Integer intOrNull(Object o) {
        Number n = num(o);
        if (n == null) return null;
        double d = n.doubleValue();
        if (d > Integer.MAX_VALUE || d < Integer.MIN_VALUE) return null;
        return (int) Math.round(d);
    }

    private static Integer nonNegative(Integer v) {
        return v != null && v >= 0 ? v : null;
    }

    /** A Monkey C Array (a List, or an array) of numbers; at most {@code max} kept; null when not an array. Non-numbers read 0. */
    private static int[] ints(Object o, int max) {
        Object[] a;
        if (o instanceof List) a = ((List<?>) o).toArray();
        else if (o instanceof Object[]) a = (Object[]) o;
        else if (o instanceof int[]) {
            int[] src = (int[]) o;
            int[] out = new int[Math.min(src.length, max)];
            System.arraycopy(src, 0, out, 0, out.length);
            return out;
        } else return null;
        int[] out = new int[Math.min(a.length, max)];
        for (int k = 0; k < out.length; k++) {
            Integer v = intOrNull(a[k]);
            out[k] = v != null ? v : 0;
        }
        return out;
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
