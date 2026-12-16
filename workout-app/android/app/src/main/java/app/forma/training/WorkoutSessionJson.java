package app.forma.training;

import java.util.ArrayList;
import java.util.List;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * JSON ⇄ {@link WorkoutMirror} model (SessionPlan / SessionSnapshot / NativeCommand of
 * src/native/workoutSession.ts). Defensive: JS numbers may arrive as Integer, Long or Double,
 * nullable fields as JSONObject.NULL, and a missing or malformed field falls back to a default
 * instead of failing the whole call.
 */
final class WorkoutSessionJson {

    private WorkoutSessionJson() {}

    /** SessionPlanStep.memo is at most 40 characters (V3-WORKOUT-UX §6.2). */
    static final int MEMO_MAX = 40;
    /** The highest movement class of the watch's rep counter (RepCount.mc, src/data/repMotion.ts). */
    static final int MV_MAX = 6;

    // ---- JS → native -------------------------------------------------------------------------

    /** Null when the object is not a usable plan (no session id). */
    static WorkoutMirror.Plan plan(JSONObject o) {
        if (o == null) return null;
        String id = str(o, "sessionId");
        if (id.isEmpty()) return null;
        WorkoutMirror.Plan p = new WorkoutMirror.Plan();
        p.sessionId = id;
        p.title = str(o, "title");
        p.startedAt = lng(o, "startedAt", 0L);
        p.units = "lb".equals(str(o, "units")) ? "lb" : "kg";
        p.locale = locale(str(o, "locale"));
        p.watchLanguage = locale(str(o, "watchLanguage"));
        p.mediaControl = o.optBoolean("mediaControl", false);
        p.garmin = o.optBoolean("garmin", true);
        String style = str(o, "notificationStyle");
        p.notificationStyle = "card".equals(style) || "live".equals(style) ? style : "auto";
        p.debugForceLive = o.optBoolean("debugForceLive", false);
        p.garminRecord = o.optBoolean("garminRecord", false);
        p.earbudChime = o.optBoolean("earbudChime", true);
        p.weekNo = Math.max(0, intv(o, "weekNo", 0));
        p.watchHeartRate = o.optBoolean("watchHeartRate", true);
        p.openWatchApp = o.optBoolean("openWatchApp", true);
        p.activityKind = "stretch".equals(str(o, "activityKind")) ? "stretch" : WorkoutWatch.KIND_STRENGTH;
        p.restDisplay = Math.max(0, intv(o, "restDisplay", 0)) & 3;
        p.watchFields = fieldCodes(o.optJSONArray("watchFields"));
        JSONArray steps = o.optJSONArray("steps");
        if (steps != null) {
            for (int k = 0; k < steps.length(); k++) {
                WorkoutMirror.Step s = step(steps.optJSONObject(k));
                if (s != null) p.steps.add(s);
            }
        }
        p.setsTotal = Math.max(0, intv(o, "setsTotal", p.steps.size()));
        p.exerciseCount = Math.max(0, intv(o, "exerciseCount", 0));
        JSONArray sets = o.optJSONArray("exerciseSets");
        if (sets != null) {
            List<WorkoutMirror.ExerciseSets> list = new ArrayList<>();
            for (int k = 0; k < sets.length(); k++) {
                JSONObject e = sets.optJSONObject(k);
                list.add(e == null ? new WorkoutMirror.ExerciseSets(0, 0) : new WorkoutMirror.ExerciseSets(intv(e, "total", 0), intv(e, "done", 0)));
            }
            p.exerciseSets = list;
        }
        return p;
    }

    private static WorkoutMirror.Step step(JSONObject o) {
        if (o == null) return null;
        WorkoutMirror.Step s = new WorkoutMirror.Step();
        s.setId = str(o, "setId");
        s.exerciseIndex = intv(o, "exerciseIndex", 0);
        s.setIndex = intv(o, "setIndex", 0);
        s.exerciseId = str(o, "exerciseId");
        s.exercise = text(o.optJSONObject("exercise"));
        s.exerciseNo = Math.max(1, intv(o, "exerciseNo", 1));
        s.exerciseCount = Math.max(s.exerciseNo, intv(o, "exerciseCount", s.exerciseNo));
        s.setNo = Math.max(1, intv(o, "setNo", 1));
        s.setCount = Math.max(s.setNo, intv(o, "setCount", s.setNo));
        String kind = str(o, "kind");
        s.kind = "warmup".equals(kind) || "drop".equals(kind) || "failure".equals(kind) ? kind : "normal";
        s.weightKg = dbl(o, "weightKg");
        s.weightLabel = text(o.optJSONObject("weightLabel"));
        s.reps = integer(o, "reps");
        s.durationSec = integer(o, "durationSec");
        s.restAfterSec = Math.max(0, intv(o, "restAfterSec", 0));
        String memo = str(o, "memo").trim();
        s.memo = memo.length() > MEMO_MAX ? memo.substring(0, MEMO_MAX) : memo;
        s.superset = o.has("superset") && !o.isNull("superset") ? Boolean.valueOf(o.optBoolean("superset", false)) : null;
        s.targetReps = integer(o, "targetReps");
        Double inc = dbl(o, "incrementKg");
        s.incrementKg = inc != null && inc > 0 ? inc : null;
        // Stretch auto pace (V3-CONTRACTS §14.1)
        String side = str(o, "side");
        s.side = "left".equals(side) || "right".equals(side) ? side : null;
        String pace = str(o, "pace");
        s.pace = "auto".equals(pace) || "manual".equals(pace) ? pace : null;
        s.cueAt = cues(o.optJSONArray("cueAt"));
        // 3.2.0 (D71): the watch's rep counter class; anything else reads as not counted.
        int mv = intv(o, "mv", 0);
        s.mv = mv >= 1 && mv <= MV_MAX ? mv : 0;
        return s;
    }

    /** The watch fields' codes (1..9, each once, in order); null when absent, empty when every field is off. */
    private static int[] fieldCodes(JSONArray a) {
        if (a == null) return null;
        List<Integer> out = new ArrayList<>();
        for (int k = 0; k < a.length(); k++) {
            int c = a.optInt(k, 0);
            if (c >= 1 && c <= 9 && !out.contains(c)) out.add(c);
        }
        int[] r = new int[out.size()];
        for (int k = 0; k < r.length; k++) r[k] = out.get(k);
        return r;
    }

    /** Sub-cue offsets: whole seconds ≥ 1, at most 8; null when none. */
    private static int[] cues(JSONArray a) {
        if (a == null || a.length() == 0) return null;
        List<Integer> out = new ArrayList<>();
        for (int k = 0; k < a.length() && out.size() < 8; k++) {
            double d = a.optDouble(k, Double.NaN);
            if (!Double.isNaN(d) && !Double.isInfinite(d) && d >= 1) out.add((int) Math.round(d));
        }
        if (out.isEmpty()) return null;
        int[] r = new int[out.size()];
        for (int k = 0; k < r.length; k++) r[k] = out.get(k);
        return r;
    }

    /** Null when the object is not a snapshot. */
    static WorkoutMirror.Snapshot snapshot(JSONObject o) {
        if (o == null) return null;
        String phase = str(o, "phase");
        if (
            !WorkoutMirror.READY.equals(phase) &&
            !WorkoutMirror.WORKING.equals(phase) &&
            !WorkoutMirror.REST.equals(phase) &&
            !WorkoutMirror.DONE.equals(phase)
        ) {
            return null;
        }
        WorkoutMirror.Snapshot s = new WorkoutMirror.Snapshot();
        s.rev = lng(o, "rev", 0L);
        s.nativeSeq = Math.max(0L, lng(o, "nativeSeq", 0L));
        s.phase = phase;
        s.stepIndex = intv(o, "stepIndex", WorkoutMirror.DONE.equals(phase) ? -1 : 0);
        s.phaseStartedAt = lng(o, "phaseStartedAt", System.currentTimeMillis());
        Double restEndsAt = dbl(o, "restEndsAt");
        s.restEndsAt = restEndsAt != null ? Math.round(restEndsAt) : null;
        s.restSec = integer(o, "restSec");
        s.pendingReps = integer(o, "pendingReps");
        s.pendingWeightKg = dbl(o, "pendingWeightKg");
        JSONObject lg = o.optJSONObject("logged");
        if (lg != null) {
            WorkoutMirror.Logged l = new WorkoutMirror.Logged();
            l.setId = str(lg, "setId");
            l.exercise = text(lg.optJSONObject("exercise"));
            l.setNo = intv(lg, "setNo", 0);
            l.setCount = intv(lg, "setCount", 0);
            Integer held = integer(lg, "durationSec"); // optional (timed sets)
            l.durationSec = held != null ? Math.max(0, held) : null;
            // v3 (optional)
            l.exerciseIndex = intv(lg, "exerciseIndex", -1);
            l.reps = integer(lg, "reps");
            l.weightKg = dbl(lg, "weightKg");
            l.pr = lg.optBoolean("pr", false);
            String moment = str(lg, "moment");
            l.moment = "pr".equals(moment) || "moreReps".equals(moment) || "moreKg".equals(moment) ? moment : null;
            l.momentValue = dbl(lg, "momentValue");
            String src = str(lg, "source");
            l.source = src.isEmpty() ? null : src;
            s.logged = l;
        }
        Double lastLogAt = dbl(o, "lastLogAt");
        s.lastLogAt = lastLogAt != null ? Math.round(lastLogAt) : null;
        JSONObject nx = o.optJSONObject("next");
        if (nx != null && WorkoutMirror.REST.equals(phase)) {
            WorkoutMirror.Next n = new WorkoutMirror.Next();
            if (nx.has("reps")) {
                n.hasReps = true;
                n.reps = integer(nx, "reps");
            }
            if (nx.has("weightKg")) {
                n.hasWeight = true;
                n.weightKg = dbl(nx, "weightKg");
            }
            if (n.hasReps || n.hasWeight) s.next = n;
        }
        s.prCount = Math.max(0, intv(o, "prCount", 0));
        Double pausedAt = dbl(o, "pausedAt");
        s.pausedAt = pausedAt != null ? Math.round(pausedAt) : null;
        String pace = str(o, "pace");
        s.pace = pace.isEmpty() ? null : pace;
        Integer holdSec = integer(o, "holdSec");
        s.holdSec = holdSec != null && holdSec > 0 ? holdSec : null;
        s.setsDone = Math.max(0, intv(o, "setsDone", 0));
        s.setsTotal = Math.max(s.setsDone, intv(o, "setsTotal", 0));
        s.exerciseNo = Math.max(0, intv(o, "exerciseNo", 0));
        s.updatedAt = lng(o, "updatedAt", 0L);
        return s;
    }

    // ---- persisted queue ---------------------------------------------------------------------

    static JSONObject command(WorkoutMirror.Command c) {
        JSONObject o = new JSONObject();
        try {
            o.put("c", c.c);
            if (c.v != null && !c.v.isNaN() && !c.v.isInfinite()) o.put("v", c.v);
            if (c.id != null) o.put("id", c.id);
            if (c.r != null && !c.r.isNaN() && !c.r.isInfinite()) o.put("r", c.r);
            if (c.hasW) o.put("w", c.w != null && !c.w.isNaN() && !c.w.isInfinite() ? (Object) c.w : JSONObject.NULL);
            if (c.ph != null) o.put("ph", c.ph);
            if (c.wg) o.put("wg", 1);
            if (c.uk != null) o.put("uk", c.uk);
            o.put("at", c.at);
            o.put("seq", c.seq);
            o.put("source", c.source);
        } catch (JSONException ignored) {
            // only for non-finite numbers, excluded above
        }
        return o;
    }

    static JSONArray commands(List<WorkoutMirror.Command> list) {
        JSONArray a = new JSONArray();
        for (WorkoutMirror.Command c : list) a.put(command(c));
        return a;
    }

    static List<WorkoutMirror.Command> commands(JSONArray a) {
        List<WorkoutMirror.Command> out = new ArrayList<>();
        if (a == null) return out;
        for (int k = 0; k < a.length(); k++) {
            JSONObject o = a.optJSONObject(k);
            if (o == null) continue;
            String c = str(o, "c");
            long seq = lng(o, "seq", -1L);
            if (!WorkoutMirror.isCommand(c) || seq <= 0) continue;
            String src = str(o, "source");
            String id = str(o, "id");
            out.add(
                new WorkoutMirror.Command(
                    c,
                    dbl(o, "v"),
                    id.isEmpty() ? null : id,
                    dbl(o, "r"),
                    dbl(o, "w"),
                    o.has("w"),
                    lng(o, "at", 0L),
                    seq,
                    WorkoutMirror.isSource(src) ? src : WorkoutMirror.SRC_NOTIFICATION,
                    str(o, "ph"),
                    o.optInt("wg", 0) == 1,
                    str(o, "uk")
                )
            );
        }
        return out;
    }

    static JSONObject parse(String raw) {
        if (raw == null || raw.isEmpty()) return null;
        try {
            return new JSONObject(raw);
        } catch (JSONException e) {
            return null;
        }
    }

    static JSONArray parseArray(String raw) {
        if (raw == null || raw.isEmpty()) return null;
        try {
            return new JSONArray(raw);
        } catch (JSONException e) {
            return null;
        }
    }

    // ---- field helpers -----------------------------------------------------------------------

    /** 'he' | 'en' | 'fr'; anything else (or missing) is 'en'. */
    private static String locale(String l) {
        return WorkoutMirror.language(l, WorkoutMirror.LANG_EN);
    }

    /** LocalizedText {he, en, fr}; a missing {@code fr} (an older JS build) falls back to {@code en} (WorkoutMirror.Text#get). */
    static WorkoutMirror.Text text(JSONObject o) {
        if (o == null) return WorkoutMirror.EMPTY;
        return new WorkoutMirror.Text(str(o, "he"), str(o, "en"), str(o, "fr"));
    }

    static String str(JSONObject o, String key) {
        Object v = o.opt(key);
        return v instanceof String ? (String) v : "";
    }

    /** A finite number, or null (missing, JSON null, NaN, not a number). */
    static Double dbl(JSONObject o, String key) {
        Object v = o.opt(key);
        if (!(v instanceof Number)) return null;
        double d = ((Number) v).doubleValue();
        return Double.isNaN(d) || Double.isInfinite(d) ? null : d;
    }

    private static Integer integer(JSONObject o, String key) {
        Double d = dbl(o, key);
        if (d == null) return null;
        return (int) Math.max(Integer.MIN_VALUE, Math.min(Integer.MAX_VALUE, Math.round(d)));
    }

    private static int intv(JSONObject o, String key, int fallback) {
        Integer v = integer(o, key);
        return v != null ? v : fallback;
    }

    static long lng(JSONObject o, String key, long fallback) {
        Double d = dbl(o, key);
        return d != null ? Math.round(d) : fallback;
    }
}
