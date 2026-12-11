package app.forma.training;

import android.content.Context;
import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * Heart rate, calories and the recording's fate from the Spotter watch app (Garmin phase 2b,
 * V3-SPEC §5.3, §7.3, §7.4; docs/V3-CONTRACTS.md "Garmin 2b"). The phone owns the stored series:
 * this class anchors each batch, appends it to a file that outlives process death, and keeps the
 * acknowledgement ({@code hg} / {@code hn}) the next watch state carries. JS drains the file
 * ({@link #read}), stores the samples and acknowledges what it stored ({@link #ack}).
 *
 * <p>Files, under {@code files/watch/}: {@code <sid>.jsonl}, one JSON line per message, and
 * {@code <sid>.meta.json}, the anchors, the received ranges and the latest values. Plain Java and
 * org.json (unit-tested on the JVM, WatchMetricsTest); every call is synchronized except
 * {@link #ackFor} and {@link #liveBpm}, which read a copy ({@link Live}), and nothing here throws: a
 * full disk or a broken file loses metrics, never the workout.
 */
final class WatchMetrics {

    static final String DIR = "watch";
    /** A bpm is shown live (card, top bar) for this long after its sample (V3-WORKOUT-UX §3.1). */
    static final long FRESH_MS = 15_000L;
    /** Lines kept per session before new batches are dropped (about 6 h at one batch every 5 s, many times the 2 h ring). */
    static final int MAX_LINES = 5_000;
    /** Files nobody touched for this long are deleted when the store opens (a session JS never drained). */
    static final long STALE_FILE_MS = 30L * 24L * 60L * 60_000L;
    /**
     * The same for a tennis match's heart rate ({@code tw…}, the tennis design §5.6). JS leaves those
     * lines unacknowledged while the match has no entry in the log (its summary may come later) and
     * gives up on them after 3 days, so a match whose summary never came would otherwise sit here.
     */
    static final long TENNIS_STALE_MS = 7L * 24L * 60L * 60_000L;

    private static WatchMetrics instance;

    static synchronized WatchMetrics get(Context ctx) {
        if (instance == null) {
            instance = new WatchMetrics(new File(ctx.getApplicationContext().getFilesDir(), DIR));
            instance.pruneStale(System.currentTimeMillis());
        }
        return instance;
    }

    /** What a message changed: the {@code 'metrics'} event (V3-CONTRACTS "Garmin 2b"). */
    static final class Update {
        String sid;
        int g;
        /** The newest non-zero sample of the batch, or null. */
        Integer bpm;
        Integer kcal;
        /** Phone time of that sample (epoch ms), or of the message when it had none. */
        long at;
        /** 'rec' only: started | saved | discarded | failed. */
        String rec;

        JSONObject toJson() {
            JSONObject o = new JSONObject();
            try {
                o.put("sid", sid).put("g", g).put("at", at);
                if (bpm != null) o.put("bpm", bpm);
                if (kcal != null) o.put("kcal", kcal);
                if (rec != null) o.put("rec", rec);
            } catch (JSONException ignored) {
                // plain values: cannot fail
            }
            return o;
        }
    }

    static final class Segment {
        /** Phone time of offset 0: min(receivedAt − e) over the batches (the least-delayed one wins). */
        long anchor = Long.MAX_VALUE;
        /** Received offsets as sorted, merged [start, end) ranges. */
        List<int[]> ranges = new ArrayList<>();
    }

    static final class Meta {
        long nextN = 1;
        final TreeMap<Integer, Segment> segments = new TreeMap<>();
        Integer bpm;
        Integer kcal;
        long at;
        int g;
        JSONObject rec;
        int lines;
    }

    /**
     * What {@link #ackFor} and {@link #liveBpm} read for one session, without this store's lock:
     * WorkoutSession builds the watch's state and the notification under its own LOCK on the main
     * thread, which must not wait there for a {@link #read} or {@link #ack} of JS (file IO over up
     * to {@link #MAX_LINES} lines). Immutable; replaced whenever the session's meta is loaded or
     * takes an hr batch, removed with its files.
     */
    static final class Live {
        static final Live NONE = new Live(null, null, 0L);
        /** {@code {hg, hn}}, or null. */
        final int[] ack;
        final Integer bpm;
        final long at;

        Live(int[] ack, Integer bpm, long at) {
            this.ack = ack;
            this.bpm = bpm;
            this.at = at;
        }

        static Live of(Meta m) {
            if (m == null) return NONE;
            int[] ack = null;
            if (!m.segments.isEmpty()) {
                Map.Entry<Integer, Segment> last = m.segments.lastEntry();
                if (!last.getValue().ranges.isEmpty()) ack = new int[] {last.getKey(), contiguousEnd(last.getValue().ranges)};
            }
            return new Live(ack, m.bpm, m.at);
        }
    }

    private final File dir;
    private final Map<String, Meta> cache = new HashMap<>();
    private final ConcurrentHashMap<String, Live> live = new ConcurrentHashMap<>();

    WatchMetrics(File dir) {
        this.dir = dir;
    }

    // ---- watch → phone ---------------------------------------------------------------------------

    /** An {@code hr} batch received at phone time {@code receivedAt} (epoch ms). Null when it was not stored. */
    synchronized Update onHr(WorkoutWatch.Hr b, long receivedAt) {
        if (b == null || !validSid(b.sid)) return null;
        Meta m = meta(b.sid);
        Segment seg = m.segments.get(b.g);
        if (seg == null) {
            seg = new Segment();
            m.segments.put(b.g, seg);
        }
        seg.anchor = anchorOf(seg.anchor, receivedAt, b.e);
        if (b.h.length > 0) seg.ranges = merge(seg.ranges, b.o, b.o + b.h.length);
        Update u = new Update();
        u.sid = b.sid;
        u.g = b.g;
        u.at = receivedAt;
        for (int k = b.h.length - 1; k >= 0; k--) {
            if (b.h[k] > 0) {
                u.bpm = b.h[k];
                u.at = seg.anchor + (b.o + k) * 1000L;
                break;
            }
        }
        u.kcal = b.kc;
        if (u.bpm != null && (m.bpm == null || u.at >= m.at || b.g > m.g)) {
            m.bpm = u.bpm;
            m.at = u.at;
            m.g = b.g;
        }
        if (b.kc != null) m.kcal = b.kc;
        live.put(b.sid, Live.of(m));
        JSONObject line = new JSONObject();
        try {
            line.put("t", "hr").put("g", b.g).put("o", b.o).put("e", b.e).put("at", receivedAt).put("a", receivedAt - b.e);
            JSONArray h = new JSONArray();
            for (int v : b.h) h.put(v);
            line.put("h", h);
            if (b.kc != null) line.put("kc", b.kc);
            if (b.dm != null) line.put("dm", b.dm);
        } catch (JSONException e) {
            return null;
        }
        append(b.sid, m, line);
        return u;
    }

    /** A {@code rec} message. Null when it was not stored. */
    synchronized Update onRec(WorkoutWatch.Rec r, long receivedAt) {
        if (r == null || !validSid(r.sid) || r.st == null) return null;
        Meta m = meta(r.sid);
        JSONObject line = new JSONObject();
        try {
            line.put("t", "rec").put("g", r.g).put("st", r.st).put("at", receivedAt);
            if (r.sp != null) line.put("sp", r.sp);
            if (r.ss != null) line.put("ss", r.ss);
            if (r.z != null) {
                JSONArray z = new JSONArray();
                for (int v : r.z) z.put(v);
                line.put("z", z);
            }
            if (r.partial) line.put("partial", true);
            if (r.err != null) line.put("err", r.err);
            if (r.dur != null) line.put("dur", r.dur);
            if (r.kc != null) line.put("kc", r.kc);
            if (r.ha != null) line.put("ha", r.ha);
            if (r.hm != null) line.put("hm", r.hm);
            if (r.laps != null) line.put("laps", r.laps);
        } catch (JSONException e) {
            return null;
        }
        if (r.kc != null) m.kcal = r.kc;
        m.rec = line;
        append(r.sid, m, line);
        Update u = new Update();
        u.sid = r.sid;
        u.g = r.g;
        u.at = receivedAt;
        u.kcal = r.kc;
        u.rec = r.st;
        return u;
    }

    // ---- phone → watch ---------------------------------------------------------------------------

    /**
     * {@code {hg, hn}} for the next state of session {@code sid}: the newest segment and how far it
     * is stored without a gap; null when none. Lock-free ({@link Live}) once the session is known.
     */
    int[] ackFor(String sid) {
        if (!validSid(sid)) return null;
        int[] a = liveOf(sid).ack;
        return a != null ? a.clone() : null;
    }

    /**
     * The newest bpm of {@code sid} when its sample is at most {@link #FRESH_MS} old at {@code now};
     * null otherwise. Lock-free ({@link Live}) once the session is known.
     */
    Integer liveBpm(String sid, long now) {
        if (!validSid(sid)) return null;
        Live l = liveOf(sid);
        return l.bpm != null && fresh(l.at, now) ? l.bpm : null;
    }

    private Live liveOf(String sid) {
        Live l = live.get(sid);
        return l != null ? l : loadLive(sid);
    }

    /** The first ask for a session in this process (an hr batch usually came first): its meta from disk. */
    private synchronized Live loadLive(String sid) {
        Live l = live.get(sid);
        if (l != null) return l;
        l = Live.of(cachedOrLoaded(sid));
        live.put(sid, l);
        return l;
    }

    // ---- JS ------------------------------------------------------------------------------------

    /**
     * getWatchMetrics({sid}): every stored line, oldest first, the anchor and acknowledged end of
     * each segment, the latest values and the last {@code rec}. {@code upTo} is the last line's
     * {@code n}: pass it to {@link #ack} once the lines are stored.
     */
    synchronized JSONObject read(String sid) {
        JSONObject out = new JSONObject();
        try {
            out.put("sid", sid);
            JSONArray lines = new JSONArray();
            out.put("lines", lines);
            out.put("segments", new JSONArray());
            out.put("upTo", 0);
            if (!validSid(sid)) return out;
            Meta m = cachedOrLoaded(sid);
            long upTo = 0;
            for (JSONObject l : readLines(sid)) {
                lines.put(l);
                upTo = Math.max(upTo, l.optLong("n", 0L));
            }
            out.put("upTo", upTo);
            if (m == null) return out;
            JSONArray segs = new JSONArray();
            for (Map.Entry<Integer, Segment> e : m.segments.entrySet()) {
                JSONObject s = new JSONObject().put("g", e.getKey()).put("hn", contiguousEnd(e.getValue().ranges));
                if (e.getValue().anchor != Long.MAX_VALUE) s.put("anchor", e.getValue().anchor);
                segs.put(s);
            }
            out.put("segments", segs);
            if (m.bpm != null || m.kcal != null) {
                JSONObject latest = new JSONObject().put("at", m.at).put("g", m.g);
                if (m.bpm != null) latest.put("bpm", m.bpm);
                if (m.kcal != null) latest.put("kcal", m.kcal);
                out.put("latest", latest);
            }
            if (m.rec != null) out.put("rec", m.rec);
        } catch (JSONException ignored) {
            // what was written goes out
        }
        return out;
    }

    /** ackWatchMetrics({sid, upToLine}): drops the lines up to {@code upToLine}; returns the lines left. Anchors and ranges stay. */
    synchronized int ack(String sid, long upToLine) {
        if (!validSid(sid)) return 0;
        Meta m = cachedOrLoaded(sid);
        List<JSONObject> keep = new ArrayList<>();
        for (JSONObject l : readLines(sid)) if (l.optLong("n", 0L) > upToLine) keep.add(l);
        File f = linesFile(sid);
        if (keep.isEmpty()) {
            if (f.exists() && !f.delete()) writeLines(f, keep);
        } else {
            writeLines(f, keep);
        }
        if (m != null) {
            m.lines = keep.size();
            saveMeta(sid, m);
        }
        return keep.size();
    }

    /**
     * dropWatchMetrics({keepSids}): deletes every session's files except these (after a backup
     * restore, V3-SPEC §4.4), and except every tennis match's ({@code tw…}): JS cannot list a match
     * whose summary has not arrived yet, and its heart rate waits for it (the tennis design §5.5).
     */
    synchronized int drop(Collection<String> keepSids) {
        Set<String> keep = new HashSet<>(keepSids != null ? keepSids : new ArrayList<>());
        int dropped = 0;
        File[] files = dir.listFiles();
        if (files == null) return 0;
        Set<String> sids = new HashSet<>();
        for (File f : files) {
            String sid = sidOf(f.getName());
            if (sid != null && !keep.contains(sid) && !WorkoutWatch.isTennisSid(sid)) {
                sids.add(sid);
                if (f.delete()) dropped++;
            }
        }
        for (String sid : sids) {
            cache.remove(sid);
            live.remove(sid);
        }
        return dropped;
    }

    /** Deletes the files of sessions not written for {@link #STALE_FILE_MS} (a tennis match's: {@link #TENNIS_STALE_MS}). */
    synchronized void pruneStale(long now) {
        File[] files = dir.listFiles();
        if (files == null) return;
        for (File f : files) {
            String sid = sidOf(f.getName());
            if (sid == null || now - f.lastModified() < staleAfter(sid)) continue;
            if (f.delete()) {
                cache.remove(sid);
                live.remove(sid);
            }
        }
    }

    // ---- pure rules (WatchMetricsTest) ----------------------------------------------------------

    /** How long the files of {@code sid} may go unwritten before {@link #pruneStale} deletes them. */
    static long staleAfter(String sid) {
        return WorkoutWatch.isTennisSid(sid) ? TENNIS_STALE_MS : STALE_FILE_MS;
    }

    /** V3-SPEC §7.3: the anchor of a segment is min(receivedAt − e). */
    static long anchorOf(long current, long receivedAt, long e) {
        return Math.min(current, receivedAt - Math.max(0L, e));
    }

    /** Adds [start, end) to sorted, merged ranges (touching ranges join). Idempotent. */
    static List<int[]> merge(List<int[]> ranges, int start, int end) {
        List<int[]> out = new ArrayList<>();
        if (end <= start) {
            for (int[] r : ranges) out.add(new int[] {r[0], r[1]});
            return out;
        }
        int s = start;
        int e = end;
        boolean placed = false;
        for (int[] r : ranges) {
            if (r[1] < s) {
                out.add(new int[] {r[0], r[1]});
            } else if (r[0] > e) {
                if (!placed) {
                    out.add(new int[] {s, e});
                    placed = true;
                }
                out.add(new int[] {r[0], r[1]});
            } else {
                s = Math.min(s, r[0]);
                e = Math.max(e, r[1]);
            }
        }
        if (!placed) out.add(new int[] {s, e});
        return out;
    }

    /**
     * {@code hn}: the end of the run that starts at the lowest received offset. A gap after it makes
     * the watch rewind and send the missing samples again (V3-SPEC §7.3); samples before it were
     * never received, and the watch does not resend what its ring no longer holds.
     */
    static int contiguousEnd(List<int[]> ranges) {
        return ranges.isEmpty() ? 0 : ranges.get(0)[1];
    }

    static boolean fresh(long sampleAt, long now) {
        return now - sampleAt <= FRESH_MS && sampleAt - now <= FRESH_MS;
    }

    /** A session id that is safe as a file name (src/core/id.ts uids are 12 letters and digits). */
    static boolean validSid(String sid) {
        return sid != null && sid.matches("[A-Za-z0-9_-]{1,64}");
    }

    /** The session id a file of this store belongs to, or null. */
    static String sidOf(String fileName) {
        String sid = null;
        if (fileName.endsWith(".jsonl")) sid = fileName.substring(0, fileName.length() - ".jsonl".length());
        else if (fileName.endsWith(".meta.json")) sid = fileName.substring(0, fileName.length() - ".meta.json".length());
        return validSid(sid) ? sid : null;
    }

    // ---- files ---------------------------------------------------------------------------------

    private File linesFile(String sid) {
        return new File(dir, sid + ".jsonl");
    }

    private File metaFile(String sid) {
        return new File(dir, sid + ".meta.json");
    }

    private Meta meta(String sid) {
        Meta m = cachedOrLoaded(sid);
        if (m == null) {
            m = new Meta();
            cache.put(sid, m);
            live.put(sid, Live.NONE);
        }
        return m;
    }

    private Meta cachedOrLoaded(String sid) {
        Meta m = cache.get(sid);
        if (m != null) return m;
        m = loadMeta(sid);
        if (m != null) {
            cache.put(sid, m);
            live.put(sid, Live.of(m));
        }
        return m;
    }

    private void append(String sid, Meta m, JSONObject line) {
        if (m.lines >= MAX_LINES) return;
        try {
            line.put("n", m.nextN);
        } catch (JSONException e) {
            return;
        }
        if (!dir.isDirectory() && !dir.mkdirs()) return;
        try (Writer w = new OutputStreamWriter(new FileOutputStream(linesFile(sid), true), StandardCharsets.UTF_8)) {
            w.write(line.toString());
            w.write('\n');
        } catch (IOException | RuntimeException e) {
            return;
        }
        m.nextN++;
        m.lines++;
        saveMeta(sid, m);
    }

    private List<JSONObject> readLines(String sid) {
        List<JSONObject> out = new ArrayList<>();
        File f = linesFile(sid);
        if (!f.isFile()) return out;
        try (BufferedReader r = new BufferedReader(new InputStreamReader(new FileInputStream(f), StandardCharsets.UTF_8))) {
            String s;
            while ((s = r.readLine()) != null) {
                if (s.trim().isEmpty()) continue;
                try {
                    out.add(new JSONObject(s));
                } catch (JSONException e) {
                    // a line cut short by process death: skipped
                }
            }
        } catch (IOException | RuntimeException ignored) {
            // what was read goes out
        }
        return out;
    }

    private void writeLines(File f, List<JSONObject> lines) {
        File tmp = new File(f.getPath() + ".tmp");
        try (Writer w = new OutputStreamWriter(new FileOutputStream(tmp, false), StandardCharsets.UTF_8)) {
            for (JSONObject l : lines) {
                w.write(l.toString());
                w.write('\n');
            }
        } catch (IOException | RuntimeException e) {
            tmp.delete();
            return;
        }
        if (!move(tmp, f)) tmp.delete();
    }

    private void saveMeta(String sid, Meta m) {
        if (!dir.isDirectory() && !dir.mkdirs()) return;
        JSONObject o = new JSONObject();
        try {
            o.put("nextN", m.nextN).put("lines", m.lines).put("at", m.at).put("g", m.g);
            if (m.bpm != null) o.put("bpm", m.bpm);
            if (m.kcal != null) o.put("kcal", m.kcal);
            if (m.rec != null) o.put("rec", m.rec);
            JSONArray segs = new JSONArray();
            for (Map.Entry<Integer, Segment> e : m.segments.entrySet()) {
                JSONArray ranges = new JSONArray();
                for (int[] r : e.getValue().ranges) ranges.put(new JSONArray().put(r[0]).put(r[1]));
                JSONObject s = new JSONObject().put("g", e.getKey()).put("ranges", ranges);
                if (e.getValue().anchor != Long.MAX_VALUE) s.put("anchor", e.getValue().anchor);
                segs.put(s);
            }
            o.put("segments", segs);
        } catch (JSONException e) {
            return;
        }
        File f = metaFile(sid);
        File tmp = new File(f.getPath() + ".tmp");
        try (Writer w = new OutputStreamWriter(new FileOutputStream(tmp, false), StandardCharsets.UTF_8)) {
            w.write(o.toString());
        } catch (IOException | RuntimeException e) {
            tmp.delete();
            return;
        }
        if (!move(tmp, f)) tmp.delete();
    }

    /** The meta file; rebuilt from the lines when it is missing or broken (process death between the two writes). Null when neither exists. */
    private Meta loadMeta(String sid) {
        Meta m = readMeta(sid);
        if (m != null) return m;
        List<JSONObject> lines = readLines(sid);
        if (lines.isEmpty()) return null;
        m = new Meta();
        for (JSONObject l : lines) {
            m.nextN = Math.max(m.nextN, l.optLong("n", 0L) + 1L);
            if (!"hr".equals(l.optString("t"))) {
                if ("rec".equals(l.optString("t"))) m.rec = l;
                continue;
            }
            int g = l.optInt("g", 1);
            Segment seg = m.segments.get(g);
            if (seg == null) {
                seg = new Segment();
                m.segments.put(g, seg);
            }
            if (l.has("a")) seg.anchor = Math.min(seg.anchor, l.optLong("a"));
            JSONArray h = l.optJSONArray("h");
            int o = l.optInt("o", 0);
            if (h != null && h.length() > 0) seg.ranges = merge(seg.ranges, o, o + h.length());
        }
        m.lines = lines.size();
        return m;
    }

    private Meta readMeta(String sid) {
        File f = metaFile(sid);
        if (!f.isFile()) return null;
        StringBuilder sb = new StringBuilder();
        try (BufferedReader r = new BufferedReader(new InputStreamReader(new FileInputStream(f), StandardCharsets.UTF_8))) {
            String s;
            while ((s = r.readLine()) != null) sb.append(s);
        } catch (IOException | RuntimeException e) {
            return null;
        }
        try {
            JSONObject o = new JSONObject(sb.toString());
            Meta m = new Meta();
            m.nextN = Math.max(1L, o.optLong("nextN", 1L));
            m.lines = Math.max(0, o.optInt("lines", 0));
            m.at = o.optLong("at", 0L);
            m.g = o.optInt("g", 0);
            if (o.has("bpm")) m.bpm = o.optInt("bpm");
            if (o.has("kcal")) m.kcal = o.optInt("kcal");
            m.rec = o.optJSONObject("rec");
            JSONArray segs = o.optJSONArray("segments");
            if (segs != null) {
                for (int k = 0; k < segs.length(); k++) {
                    JSONObject s = segs.optJSONObject(k);
                    if (s == null) continue;
                    Segment seg = new Segment();
                    seg.anchor = s.optLong("anchor", Long.MAX_VALUE);
                    JSONArray ranges = s.optJSONArray("ranges");
                    if (ranges != null) {
                        for (int i = 0; i < ranges.length(); i++) {
                            JSONArray r = ranges.optJSONArray(i);
                            if (r != null && r.length() == 2) seg.ranges = merge(seg.ranges, r.optInt(0), r.optInt(1));
                        }
                    }
                    m.segments.put(s.optInt("g", 1), seg);
                }
            }
            // the line count from the file itself (a crash between the append and the meta write)
            List<JSONObject> lines = readLines(sid);
            m.lines = lines.size();
            for (JSONObject l : lines) m.nextN = Math.max(m.nextN, l.optLong("n", 0L) + 1L);
            return m;
        } catch (JSONException e) {
            return null;
        }
    }

    /**
     * {@code from} renamed to {@code to} in one step, replacing it: rename(2) on the phone, as
     * File.renameTo there, but also where renameTo cannot replace a file (a Windows JVM in the tests).
     */
    private static boolean move(File from, File to) {
        try {
            Files.move(from.toPath(), to.toPath(), StandardCopyOption.ATOMIC_MOVE);
            return true;
        } catch (IOException | RuntimeException e) {
            return false;
        }
    }
}
