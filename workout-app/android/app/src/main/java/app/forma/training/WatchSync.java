package app.forma.training;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * Watch sync v4 (D38, the sync design §5), phone side: the per-watch acknowledgement
 * ({@link Ack}) and how one batch of watch presses ({@code cs}) is resolved against the mirror
 * ({@link #resolve}). Plain Java, unit-tested on the JVM. Each function mirrors its counterpart
 * in src/native/workoutSession.ts (watchAckOnMessage, withWatchSync, watchEntryToNative,
 * resolveWatchBatch, watchAckOnSnapshot); the shared fixture's {@code watch} section replays both
 * (WorkoutWatchSyncTest, liveView.test.ts).
 */
final class WatchSync {

    private WatchSync() {}

    /** At most this many entries in one {@code cs} list (the watch refuses a press beyond it). */
    static final int CS_MAX = 16;
    /** Back-dating: a press may have waited this long in transit and queues before the phone got it. */
    static final long TRANSIT_MAX_MS = 15_000L;

    // ---- the acknowledgement -------------------------------------------------------------------

    /**
     * The phone's record of one watch (WatchAck, persisted per device id): the run {@code ws} it
     * acknowledges, the last handled {@code q}, a deferred undo ({@code dq}, and {@code dseq} its
     * queued command's seq), the time of the last applied watch command ({@code lastAt}, epoch ms:
     * watch command times never go back) and the echo of the last message ({@code echoT0} its
     * {@code t0}, {@code echoAt} epoch ms received), and the run before {@code ws} ({@code pws}, 0 =
     * none): a late copy of one of its messages changes nothing. Immutable.
     */
    static final class Ack {
        final long ws;
        final long lastQ;
        final long dq;
        final long dseq;
        final long lastAt;
        final Long echoT0;
        final Long echoAt;
        final long pws;

        Ack(long ws, long lastQ, long dq, long dseq, long lastAt, Long echoT0, Long echoAt) {
            this(ws, lastQ, dq, dseq, lastAt, echoT0, echoAt, 0L);
        }

        Ack(long ws, long lastQ, long dq, long dseq, long lastAt, Long echoT0, Long echoAt, long pws) {
            this.ws = ws;
            this.lastQ = lastQ;
            this.dq = dq;
            this.dseq = dseq;
            this.lastAt = lastAt;
            this.echoT0 = echoT0;
            this.echoAt = echoAt;
            this.pws = pws;
        }

        JSONObject toJson() {
            JSONObject o = new JSONObject();
            try {
                o.put("ws", ws);
                o.put("lastQ", lastQ);
                o.put("dq", dq);
                o.put("dseq", dseq);
                o.put("lastAt", lastAt);
                o.put("echoT0", echoT0 != null ? (Object) echoT0 : JSONObject.NULL);
                o.put("echoAt", echoAt != null ? (Object) echoAt : JSONObject.NULL);
                if (pws != 0L) o.put("pws", pws);
            } catch (JSONException ignored) {
                // longs only
            }
            return o;
        }

        /** From {@link #toJson} (or the fixture's {@code ack}); null when unusable. */
        static Ack fromJson(JSONObject o) {
            if (o == null || !o.has("ws")) return null;
            try {
                return new Ack(o.getLong("ws"), o.optLong("lastQ", 0L), o.optLong("dq", 0L), o.optLong("dseq", 0L), o.optLong("lastAt", 0L), optLong(o, "echoT0"), optLong(o, "echoAt"), o.optLong("pws", 0L));
            } catch (JSONException e) {
                return null;
            }
        }

        private static Long optLong(JSONObject o, String k) {
            return o.has(k) && !o.isNull(k) ? o.optLong(k) : null;
        }

        /** Equal but for the echo ({@code echoT0}, {@code echoAt}), which moves with every message. */
        boolean sameButEcho(Ack a) {
            return a != null && ws == a.ws && lastQ == a.lastQ && dq == a.dq && dseq == a.dseq && lastAt == a.lastAt && pws == a.pws;
        }

        @Override
        public boolean equals(Object x) {
            if (!(x instanceof Ack)) return false;
            Ack a = (Ack) x;
            return ws == a.ws && lastQ == a.lastQ && dq == a.dq && dseq == a.dseq && lastAt == a.lastAt && WorkoutMirror.same(echoT0, a.echoT0) && WorkoutMirror.same(echoAt, a.echoAt) && pws == a.pws;
        }

        @Override
        public int hashCode() {
            return (int) (ws * 31 + lastQ * 17 + dq);
        }

        @Override
        public String toString() {
            return toJson().toString();
        }
    }

    /** isWatchRunBefore: a late message of the run before the acknowledged one ({@code pws}). */
    static boolean runBefore(Ack ack, long ws) {
        return ack != null && ack.ws != ws && ack.pws != 0L && ack.pws == ws;
    }

    /**
     * watchAckOnMessage: any message carrying {@code ws} / {@code t0}. A new run resets the acks and
     * remembers the one before ({@code pws}); the echo follows. A late message of that run before
     * changes nothing.
     */
    static Ack onMessage(Ack ack, long ws, Long t0, long receivedAt) {
        if (runBefore(ack, ws)) return ack;
        // dseq stays: the undo it names still waits for JS (DONE's undo stays rejected until then)
        Ack base = ack != null && ack.ws == ws ? ack : new Ack(ws, 0L, 0L, ack != null ? ack.dseq : 0L, ack != null ? ack.lastAt : 0L, null, null, ack != null ? ack.ws : 0L);
        if (t0 == null) return base;
        return new Ack(base.ws, base.lastQ, base.dq, base.dseq, base.lastAt, t0, receivedAt, base.pws);
    }

    /** watchAckOnSnapshot: a JS snapshot with {@code nativeSeq} was accepted; a deferred undo it covers is done (null: nothing changes). */
    static Ack onSnapshot(Ack ack, long nativeSeq) {
        if (ack == null || ack.dseq <= 0L || nativeSeq < ack.dseq) return null;
        return new Ack(ack.ws, ack.lastQ, 0L, 0L, ack.lastAt, ack.echoT0, ack.echoAt, ack.pws);
    }

    /**
     * The ack a send of a state carries (GarminLink): {@code live}, except that an undo still
     * deferred when the state was built ({@code built}, pinned by WorkoutSession) keeps its
     * {@code ad}. A JS snapshot settles the deferral on the plugin thread before the state that shows
     * the undo reaches the main thread; the older state sent in between without {@code ad} would
     * tell the watch the undo was not done ("Not undone", then the undo arrives silently).
     */
    static Ack asBuilt(Ack built, Ack live) {
        if (built == null || live == null || built.ws != live.ws || built.dq <= 0L || live.dq > 0L) return live;
        return new Ack(live.ws, live.lastQ, built.dq, built.dseq, live.lastAt, live.echoT0, live.echoAt, live.pws);
    }

    /**
     * withWatchSync: the keys a level-4 device gets at send. {@code tp} (session ms now) with a
     * plan ({@code startedAt}); {@code aw} / {@code aq} (once it sent a v4 message), {@code ad} (a
     * deferred undo); {@code tw} / {@code tr} (the echo of its last message in this plan).
     */
    static void put(Map<String, Object> m, Long startedAt, Ack ack, long now) {
        if (startedAt != null) m.put("tp", clampInt(now - startedAt));
        if (ack == null) return;
        m.put("aw", clampInt(ack.ws));
        m.put("aq", clampInt(ack.lastQ));
        if (ack.dq > 0L) m.put("ad", clampInt(ack.dq));
        if (startedAt != null && ack.echoT0 != null && ack.echoAt != null && ack.echoAt >= startedAt) {
            m.put("tw", clampInt(ack.echoT0));
            m.put("tr", clampInt(ack.echoAt - startedAt));
        }
    }

    // ---- resolution (design §5.4-5.5) ----------------------------------------------------------

    /** The phone's cursor as the resolution reads it, after the entries applied so far (WatchBatchView). */
    static final class View {
        final String phase;
        /** The cursor set (null once done). */
        final String setId;
        /** Rest: the set just logged (null when none). */
        final String loggedSetId;
        final long phaseStartedAt;
        final Long lastLogAt;

        View(String phase, String setId, String loggedSetId, long phaseStartedAt, Long lastLogAt) {
            this.phase = phase;
            this.setId = setId;
            this.loggedSetId = loggedSetId;
            this.phaseStartedAt = phaseStartedAt;
            this.lastLogAt = lastLogAt;
        }

        /** The mirror's derived state (under WorkoutSession's LOCK). */
        static View of(WorkoutMirror m) {
            WorkoutMirror.Snapshot s = m.state();
            WorkoutMirror.Step step = m.currentStep();
            boolean done = WorkoutMirror.DONE.equals(s.phase);
            String logged = WorkoutMirror.REST.equals(s.phase) && s.logged != null ? s.logged.setId : null;
            return new View(s.phase, done || step == null ? null : step.setId, logged, s.phaseStartedAt, s.lastLogAt);
        }
    }

    /** The mirror command an entry applies as (always {@code wg}). */
    static final class Native {
        final String c;
        final String id;
        final Double v;
        final Double r;
        final String ph;
        final String uk;

        Native(String c, String id, Double v, Double r, String ph, String uk) {
            this.c = c;
            this.id = id;
            this.v = v;
            this.r = r;
            this.ph = ph;
            this.uk = uk;
        }
    }

    /** What applying one command did: the command queued (its seq) and whether the state changed. */
    static final class Applied {
        final WorkoutMirror.Command cmd;
        final boolean changed;

        Applied(WorkoutMirror.Command cmd, boolean changed) {
            this.cmd = cmd;
            this.changed = changed;
        }
    }

    /** The phone the batch is applied to (WatchBatchHost; WorkoutSession: the mirror under its LOCK). */
    interface Host {
        View view();

        /** Queues and applies {@code cmd} at {@code at} (source 'watch', {@code wg}). */
        Applied apply(Native cmd, long at);
    }

    /** Per new entry, in q order: applied (with its back-dated time) or rejected. */
    static final class EntryResult {
        final long q;
        final boolean applied;
        /** Epoch ms; null when rejected. */
        final Long at;

        EntryResult(long q, boolean applied, Long at) {
            this.q = q;
            this.applied = applied;
            this.at = at;
        }
    }

    static final class Result {
        final Ack ack;
        /** The commands queued, in order (JS replays exactly these). */
        final List<WorkoutMirror.Command> commands;
        final List<EntryResult> entries;

        Result(Ack ack, List<WorkoutMirror.Command> commands, List<EntryResult> entries) {
            this.ack = ack;
            this.commands = Collections.unmodifiableList(commands);
            this.entries = Collections.unmodifiableList(entries);
        }
    }

    /**
     * watchEntryToNative (design §5.4): the command an entry applies as against the cursor now, or
     * null (rejected: an unknown set, another set than the cursor, or the wrong phase). {@code sk}
     * -1 means the cursor: only a start in READY / REST and a log in WORKING (and an undo of the
     * logged set in DONE, the plain undo).
     */
    static Native toNative(WorkoutWatch.Entry e, WorkoutMirror.Plan plan, View view) {
        if (e == null || !e.valid || view == null) return null;
        String phase = view.phase;
        String cursor = view.setId;
        String id = e.sk < 0 || e.sk > Integer.MAX_VALUE ? null : WorkoutWatch.setIdForStepKey(plan, (int) e.sk);
        boolean bound = id != null && id.equals(cursor);
        boolean startable = WorkoutMirror.READY.equals(phase) || WorkoutMirror.REST.equals(phase);
        boolean working = WorkoutMirror.WORKING.equals(phase);
        boolean rest = WorkoutMirror.REST.equals(phase);
        switch (e.c) {
            case "start":
                if (!startable || cursor == null) return null;
                return e.sk == -1 || bound ? cmd(WorkoutMirror.C_START, cursor) : null;
            case "log":
                if (e.sk == -1) return working && cursor != null ? cmd(WorkoutMirror.C_LOG, cursor) : null;
                if (!bound || WorkoutMirror.DONE.equals(phase)) return null;
                return new Native(WorkoutMirror.C_LOG, cursor, null, e.v > 0 ? (Double) (double) Math.round(e.v) : null, null, null);
            case "reps":
                return rest && bound && view.loggedSetId != null ? new Native(WorkoutMirror.C_REPS, view.loggedSetId, e.v, null, null, null) : null;
            case "nreps":
                return bound && e.v >= 0 ? new Native(WorkoutMirror.C_NEXT, cursor, null, (double) Math.round(e.v), null, null) : null;
            case "skip":
                return rest && bound ? cmd(WorkoutMirror.C_END_REST, cursor) : null;
            case "undo":
                if ("s".equals(e.x)) return working && bound ? new Native(WorkoutMirror.C_UNDO, cursor, null, null, null, WorkoutMirror.UK_START) : null;
                if (!"l".equals(e.x)) return null;
                if (e.sk == -1) return WorkoutMirror.DONE.equals(phase) ? cmd(WorkoutMirror.C_UNDO, null) : null;
                return rest && bound && view.loggedSetId != null ? cmd(WorkoutMirror.C_UNDO, view.loggedSetId) : null;
            case "finish":
                return working && bound ? cmd(WorkoutMirror.C_FINISH, cursor) : null;
            case "pause":
                return bound ? cmd(WorkoutMirror.C_PAUSE, null) : null;
            case "resume":
                return bound ? cmd(WorkoutMirror.C_RESUME, null) : null;
            case "hold": {
                if (!bound || e.v < 1) return null;
                String ph = WorkoutMirror.PH_HOLD.equals(e.x) || WorkoutMirror.PH_COUNTDOWN.equals(e.x) ? e.x : null;
                return new Native(WorkoutMirror.C_SET_HOLD, cursor, (double) Math.round(e.v), null, ph, null);
            }
            case "ae":
                return bound ? cmd(WorkoutMirror.C_AUTO_END, cursor) : null;
            case "as":
                return bound ? cmd(WorkoutMirror.C_AUTO_START, cursor) : null;
            default:
                return null;
        }
    }

    private static Native cmd(String c, String id) {
        return new Native(c, id, null, null, null, null);
    }

    /**
     * resolveWatchBatch (design §5.4-5.6): one batch.
     * <ol>
     *   <li>The run: a new {@code ws} resets {@code lastQ} and {@code dq} ({@code dseq} stays
     *       until JS answers the undo) and keeps the old one as {@code pws}; a late message of that
     *       run before changes nothing (its presses were handled before it ended, and the screen
     *       they were made on is gone). The echo is the message's {@code t0}.</li>
     *   <li>{@code accept} false (no session to apply to) or a message for another session
     *       ({@code sid}): every entry is rejected, and still acknowledged.</li>
     *   <li>Entries with q &gt; lastQ, in q order, each q once (a repeat in the message is
     *       skipped); a malformed one is rejected and counted.</li>
     *   <li>Back-dating per entry (R = receivedAt): age = max(0, (int) (t0 − pl)) (0 without t0);
     *       hi = R − age; lo = hi − {@link #TRANSIT_MAX_MS}; raw = pt ≠ −1 ? startedAt + pt : hi;
     *       over = max(0, max over the well-formed new entries of raw − R); floor = max(phase start,
     *       lastLogAt, ack.lastAt, startedAt) read after the entry before; at = max(max(lo, floor),
     *       min(raw − over, hi)).</li>
     *   <li>A valid entry is applied ({@code wg}) and {@code lastAt = at}; a valid undo that changes
     *       nothing natively is deferred ({@code dq} = q, {@code dseq} = its seq). An undo that
     *       names no set (DONE's) is rejected while one waits for JS ({@code dseq}, in this run or
     *       the one before): it was pressed on the screen that one undoes, and would undo a second
     *       set. After every entry {@code lastQ = q}.</li>
     * </ol>
     */
    static Result resolve(WorkoutMirror.Plan plan, WorkoutWatch.Message msg, Ack before, long receivedAt, boolean accept, Host host) {
        long R = receivedAt;
        if (msg.ws != null && runBefore(before, msg.ws)) return new Result(before, new ArrayList<>(), new ArrayList<>());
        Ack ack = onMessage(before, msg.ws != null ? msg.ws : 0L, msg.t0, R);
        long lastQ = ack.lastQ;
        long dq = ack.dq;
        long dseq = ack.dseq;
        long lastAt = ack.lastAt;
        List<WorkoutWatch.Entry> fresh = new ArrayList<>();
        if (msg.cs != null) for (WorkoutWatch.Entry e : msg.cs) if (e.q > lastQ) fresh.add(e);
        fresh.sort((a, b) -> Long.compare(a.q, b.q)); // stable: a repeated q keeps its first entry first
        boolean apply = accept && plan != null && host != null && msg.sid != null && msg.sid.equals(plan.sessionId);
        long over = 0L;
        if (apply) for (WorkoutWatch.Entry e : fresh) if (e.valid) over = Math.max(over, raw(e, plan, msg.t0, R) - R);
        List<WorkoutMirror.Command> commands = new ArrayList<>();
        List<EntryResult> entries = new ArrayList<>();
        for (WorkoutWatch.Entry e : fresh) {
            if (e.q <= lastQ) continue; // a q repeated inside this message: handled already
            boolean applied = false;
            Long at = null;
            if (apply && e.valid) {
                View view = host.view();
                Native n = toNative(e, plan, view);
                if (n != null && !(WorkoutMirror.C_UNDO.equals(n.c) && n.id == null && dseq > 0L)) {
                    long hi = R - age(e, msg.t0);
                    long lo = hi - TRANSIT_MAX_MS;
                    long floor = Math.max(Math.max(view.phaseStartedAt, view.lastLogAt != null ? view.lastLogAt : 0L), Math.max(lastAt, plan.startedAt));
                    long a = Math.max(Math.max(lo, floor), Math.min(raw(e, plan, msg.t0, R) - over, hi));
                    Applied r = host.apply(n, a);
                    if (r != null && r.cmd != null) {
                        commands.add(r.cmd);
                        applied = true;
                        at = a;
                        lastAt = a;
                        if (WorkoutMirror.C_UNDO.equals(n.c) && !r.changed) {
                            dq = e.q;
                            dseq = r.cmd.seq;
                        }
                    }
                }
            }
            entries.add(new EntryResult(e.q, applied, at));
            lastQ = e.q;
        }
        return new Result(new Ack(ack.ws, lastQ, dq, dseq, lastAt, ack.echoT0, ack.echoAt, ack.pws), commands, entries);
    }

    /** How long the press waited on the watch before this transmit: two readings of its 32-bit timer. */
    private static long age(WorkoutWatch.Entry e, Long t0) {
        return t0 == null ? 0L : Math.max(0, (int) (t0 - e.pl));
    }

    private static long raw(WorkoutWatch.Entry e, WorkoutMirror.Plan plan, Long t0, long R) {
        return e.pt != -1L ? plan.startedAt + e.pt : R - age(e, t0);
    }

    private static int clampInt(long v) {
        return (int) Math.max(Integer.MIN_VALUE, Math.min(Integer.MAX_VALUE, v));
    }
}
