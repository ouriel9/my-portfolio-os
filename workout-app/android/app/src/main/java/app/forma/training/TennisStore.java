package app.forma.training;

import android.content.Context;
import android.content.SharedPreferences;
import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * Tennis on the watch (the tennis design §5.2, §5.4): the match summaries the watch sent, until JS
 * has put each in the log. One file per match, {@code files/tennis/<mid>.json}, holds the newest
 * revision {@code v}; JS lists them ({@link #list}) and acknowledges each ({@link #ack}), which
 * deletes the file and leaves a tombstone {@code mid → v} (the newest {@link #MAX_TOMBS}, in
 * SharedPreferences {@value #PREFS}). A resend the phone already holds or finished with is
 * acknowledged to the watch again and not delivered to JS again.
 *
 * <p>A malformed body (WorkoutWatch.tennisProblem) is kept for diagnostics, flagged {@code bad}, and
 * acknowledged to the watch, so it stops sending it. JS never acknowledges one, so it is capped
 * ({@link #MAX_BAD}) and expires ({@link #BAD_KEEP_MS}); every file is capped too
 * ({@link #MAX_FILES}, {@link #KEEP_MS}). A file that goes that way leaves its tombstone.
 *
 * <p>Plain Java and org.json (unit-tested on the JVM, TennisStoreTest). Every call is synchronized
 * and nothing here throws: a full disk or a broken file loses a summary (the watch then sends it
 * again, or the Garmin import brings the score back), never the app.
 */
final class TennisStore {

    static final String DIR = "tennis";
    static final String PREFS = "spotter_tennis";
    static final String K_TOMBS = "tombs";
    /** Tombstones kept, the newest (written last) first to stay. */
    static final int MAX_TOMBS = 200;
    /** Malformed summaries kept for diagnostics, and for how long. */
    static final int MAX_BAD = 10;
    static final long BAD_KEEP_MS = 7L * 24L * 3600_000L;
    /** Summaries kept in all (JS normally takes each within seconds), and for how long. */
    static final int MAX_FILES = 50;
    static final long KEEP_MS = 60L * 24L * 3600_000L;

    /** Where the tombstones live (SharedPreferences on the phone, a map in the tests). */
    interface Kv {
        String get(String key);

        void put(String key, String value);
    }

    /** Puts a rename in the directory on disk ({@link #FSYNC_DIR} on the phone, a recorder in the tests). */
    interface DirSync {
        void sync(File dir);
    }

    /**
     * An fsync of the directory itself, through a read-only channel. Best effort: where a directory
     * cannot be opened (a Windows JVM) nothing is synced, the rename reaches the disk at the file
     * system's next commit, and a power cut before that leaves the whole .tmp to {@link #settle}.
     */
    static final DirSync FSYNC_DIR = d -> {
        try (FileChannel ch = FileChannel.open(d.toPath(), StandardOpenOption.READ)) {
            ch.force(true);
        } catch (IOException | RuntimeException ignored) {
            // the write still counts: failing it here would leave JS untold (its resend is found stored)
        }
    };

    private static TennisStore instance;

    static synchronized TennisStore get(Context ctx) {
        if (instance == null) {
            Context app = ctx.getApplicationContext();
            final SharedPreferences p = app.getSharedPreferences(PREFS, Context.MODE_PRIVATE);
            instance = new TennisStore(new File(app.getFilesDir(), DIR), new Kv() {
                @Override
                public String get(String key) {
                    try {
                        return p.getString(key, null);
                    } catch (RuntimeException e) {
                        return null; // another type under the key: no tombstones
                    }
                }

                @Override
                public void put(String key, String value) {
                    p.edit().putString(key, value).apply();
                }
            });
            instance.prune(System.currentTimeMillis());
        }
        return instance;
    }

    /** One stored summary. */
    static final class Entry {
        final String mid;
        final int v;
        /** Null when well formed; else what failed (WorkoutWatch.Tennis#bad). */
        final String bad;
        /** When the phone received it (epoch ms). */
        final long at;
        /** The summary as JSON text. */
        final String json;

        Entry(String mid, int v, String bad, long at, String json) {
            this.mid = mid;
            this.v = v;
            this.bad = bad;
            this.at = at;
            this.json = json;
        }
    }

    /** What a summary the watch sent did ({@link #receive}). */
    static final class Received {
        /** Acknowledge it to the watch ({@code tk}): it is stored, or the phone is done with it. */
        final boolean ack;
        /** The revision {@code tk} carries: the highest the phone holds or finished for this match. */
        final int v;
        /** A new or newer revision is stored: JS is told ('tennis' event). */
        final boolean stored;

        Received(boolean ack, int v, boolean stored) {
            this.ack = ack;
            this.v = v;
            this.stored = stored;
        }
    }

    private final File dir;
    private final Kv kv;
    private final DirSync dirSync;
    /** mid → v, oldest first; null until loaded. */
    private LinkedHashMap<String, Integer> tombs;

    TennisStore(File dir, Kv kv) {
        this(dir, kv, FSYNC_DIR);
    }

    TennisStore(File dir, Kv kv, DirSync dirSync) {
        this.dir = dir;
        this.kv = kv;
        this.dirSync = dirSync;
    }

    // ---- the watch ---------------------------------------------------------------------------------

    /**
     * A summary the watch sent, at phone time {@code now} (epoch ms):
     * <ul>
     *   <li>a revision at or below the match's tombstone, or at or below the one stored: acknowledged
     *       again, not stored, JS not told;</li>
     *   <li>a malformed revision over a well-formed one still waiting for JS: acknowledged and
     *       dropped (the good one is not lost to a broken resend);</li>
     *   <li>else written in place of what the match held; JS is told.</li>
     * </ul>
     * A write that fails is not acknowledged, so the watch sends it again.
     */
    synchronized Received receive(WorkoutWatch.Tennis t, long now) {
        if (t == null || !WorkoutWatch.isMatchId(t.mid) || t.v < 1 || t.v > WorkoutWatch.TENNIS_V_MAX) return new Received(false, 0, false);
        int tomb = tombstone(t.mid);
        if (t.v <= tomb) return new Received(true, tomb, false);
        Entry cur = read(t.mid);
        if (cur != null && t.v <= cur.v) return new Received(true, cur.v, false);
        if (cur != null && cur.bad == null && t.isBad()) return new Received(true, t.v, false);
        if (!write(new Entry(t.mid, t.v, t.bad, now, t.json))) return new Received(false, 0, false);
        prune(now);
        return new Received(true, t.v, true);
    }

    // ---- JS ------------------------------------------------------------------------------------

    /** Every stored summary, the oldest match first (by its id, the start time). */
    synchronized List<Entry> list() {
        List<Entry> out = new ArrayList<>();
        for (String mid : mids()) {
            Entry e = read(mid);
            if (e != null) out.add(e);
        }
        Collections.sort(out, (x, y) -> Long.compare(startOf(x.mid), startOf(y.mid)));
        return out;
    }

    /**
     * getTennisMatches(): {@code {matches: [{mid, v, json, bad?, why?}]}}: {@code json} the summary
     * as JSON text; {@code bad: true} and {@code why} (the key that failed) for a malformed one.
     */
    synchronized JSONObject listJson() {
        JSONObject out = new JSONObject();
        JSONArray matches = new JSONArray();
        try {
            out.put("matches", matches);
            for (Entry e : list()) {
                JSONObject m = new JSONObject().put("mid", e.mid).put("v", e.v).put("json", e.json);
                if (e.bad != null) m.put("bad", true).put("why", e.bad);
                matches.put(m);
            }
        } catch (JSONException ignored) {
            // plain values: cannot fail
        }
        return out;
    }

    /**
     * ackTennisMatch({mid, v}): JS has the match in the log at revision {@code v}. The stored file
     * goes only when its revision is ≤ {@code v} (a newer one stored between the list and the ack
     * stays); the tombstone becomes {@code mid → max(tombstone, v)}. False when {@code mid} or
     * {@code v} is not valid.
     */
    synchronized boolean ack(String mid, long v) {
        if (!WorkoutWatch.isMatchId(mid) || v < 1 || v > WorkoutWatch.TENNIS_V_MAX) return false;
        Entry cur = read(mid);
        if (cur != null && cur.v <= v) delete(mid);
        else if (cur == null) fileOf(mid).delete(); // an unreadable file under that name
        bury(mid, (int) v);
        return true;
    }

    /** The match's tombstone: the revision JS finished with, 0 when none. */
    synchronized int tombstone(String mid) {
        Integer v = tombs().get(mid);
        return v != null ? v : 0;
    }

    /**
     * Drops what JS will never take: leftovers of a cut write ({@link #settle}), unreadable files,
     * malformed summaries past {@link #BAD_KEEP_MS} or beyond {@link #MAX_BAD}, any summary past
     * {@link #KEEP_MS} or beyond {@link #MAX_FILES} (the oldest received first). Each dropped
     * summary leaves its tombstone.
     */
    synchronized void prune(long now) {
        File[] files = dir.listFiles();
        if (files == null) return;
        for (File f : files) if (f.getName().endsWith(".tmp")) settle(f);
        files = dir.listFiles();
        if (files == null) return;
        List<Entry> bad = new ArrayList<>();
        List<Entry> all = new ArrayList<>();
        for (File f : files) {
            String name = f.getName();
            String mid = name.endsWith(".json") ? name.substring(0, name.length() - ".json".length()) : null;
            if (!WorkoutWatch.isMatchId(mid)) continue;
            Entry e = read(mid);
            if (e == null) {
                f.delete();
                continue;
            }
            if (now - e.at > (e.bad != null ? BAD_KEEP_MS : KEEP_MS)) {
                drop(e);
                continue;
            }
            all.add(e);
            if (e.bad != null) bad.add(e);
        }
        Collections.sort(bad, (x, y) -> Long.compare(x.at, y.at));
        while (bad.size() > MAX_BAD) {
            Entry e = bad.remove(0);
            drop(e);
            all.remove(e);
        }
        Collections.sort(all, (x, y) -> Long.compare(x.at, y.at));
        while (all.size() > MAX_FILES) drop(all.remove(0));
    }

    // ---- tombstones --------------------------------------------------------------------------------

    private LinkedHashMap<String, Integer> tombs() {
        if (tombs != null) return tombs;
        tombs = parseTombs(kv.get(K_TOMBS));
        return tombs;
    }

    /** {@code [[mid, v], ...]}, oldest first; anything unreadable is skipped. */
    static LinkedHashMap<String, Integer> parseTombs(String text) {
        LinkedHashMap<String, Integer> out = new LinkedHashMap<>();
        if (text == null) return out;
        try {
            JSONArray a = new JSONArray(text);
            for (int k = 0; k < a.length(); k++) {
                JSONArray e = a.optJSONArray(k);
                if (e == null || e.length() < 2) continue;
                String mid = e.optString(0, null);
                int v = e.optInt(1, 0);
                if (!WorkoutWatch.isMatchId(mid) || v < 1) continue;
                out.remove(mid);
                out.put(mid, v);
            }
        } catch (JSONException | RuntimeException ignored) {
            // a broken value: no tombstones (a resend is then stored again, and JS finds it in the log)
        }
        trim(out);
        return out;
    }

    /** {@code mid → max(tombstone, v)}, now the newest; the oldest beyond {@link #MAX_TOMBS} go. */
    private void bury(String mid, int v) {
        LinkedHashMap<String, Integer> t = tombs();
        Integer had = t.remove(mid);
        t.put(mid, had != null ? Math.max(had, v) : v);
        trim(t);
        JSONArray a = new JSONArray();
        for (Map.Entry<String, Integer> e : t.entrySet()) a.put(new JSONArray().put(e.getKey()).put(e.getValue()));
        try {
            kv.put(K_TOMBS, a.toString());
        } catch (RuntimeException ignored) {
            // kept in memory for this process
        }
    }

    private static void trim(LinkedHashMap<String, Integer> t) {
        Iterator<String> it = t.keySet().iterator();
        int extra = t.size() - MAX_TOMBS;
        while (extra-- > 0 && it.hasNext()) {
            it.next();
            it.remove();
        }
    }

    // ---- files ---------------------------------------------------------------------------------

    /** The start in epoch seconds a match id names ({@code tw} + digits). */
    static long startOf(String mid) {
        try {
            return Long.parseLong(mid.substring(2));
        } catch (RuntimeException e) {
            return Long.MAX_VALUE;
        }
    }

    private File fileOf(String mid) {
        return new File(dir, mid + ".json");
    }

    private List<String> mids() {
        List<String> out = new ArrayList<>();
        File[] files = dir.listFiles();
        if (files == null) return out;
        for (File f : files) {
            String name = f.getName();
            if (!name.endsWith(".json")) continue;
            String mid = name.substring(0, name.length() - ".json".length());
            if (WorkoutWatch.isMatchId(mid)) out.add(mid);
        }
        return out;
    }

    /** A summary that goes without JS: its file, and a tombstone for its revision. */
    private void drop(Entry e) {
        delete(e.mid);
        bury(e.mid, e.v);
    }

    private void delete(String mid) {
        fileOf(mid).delete();
    }

    /**
     * A temporary file a write left: a whole revision newer than the match's tombstone and than what
     * its file holds is put in place (the rename never reached the disk, but the watch was told and
     * dropped its copy); anything else, a cut write or one already done with, goes.
     */
    private void settle(File tmp) {
        String name = tmp.getName();
        String mid = name.endsWith(".json.tmp") ? name.substring(0, name.length() - ".json.tmp".length()) : null;
        Entry e = WorkoutWatch.isMatchId(mid) ? read(tmp, mid) : null;
        if (e != null && e.v > tombstone(mid)) {
            Entry cur = read(mid);
            if ((cur == null || e.v > cur.v) && move(tmp, fileOf(mid))) return;
        }
        tmp.delete();
    }

    /** The stored entry of {@code mid}, or null when there is none or it cannot be read. */
    private Entry read(String mid) {
        return read(fileOf(mid), mid);
    }

    /** The entry file {@code f} holds for {@code mid}, or null when it cannot be read. */
    private static Entry read(File f, String mid) {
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
            int v = o.optInt("v", 0);
            String json = o.optString("json", null);
            if (!mid.equals(o.optString("mid", null)) || v < 1 || v > WorkoutWatch.TENNIS_V_MAX || json == null) return null;
            String bad = o.has("bad") ? o.optString("bad", "bad") : null;
            return new Entry(mid, v, bad, o.optLong("at", 0L), json);
        } catch (JSONException | RuntimeException e) {
            return null;
        }
    }

    /**
     * Written whole or not at all (a temporary file, then a rename), and on disk before it counts:
     * the ack that follows at once ({@code tk}) makes the watch drop its own copy, so the bytes are
     * synced before the rename and the directory after it (a phone that loses power right after
     * still holds the summary, under its name: the rename alone reaches the disk only at the file
     * system's next journal commit or checkpoint).
     */
    private boolean write(Entry e) {
        if (!dir.isDirectory() && !dir.mkdirs()) return false;
        String text;
        try {
            JSONObject o = new JSONObject().put("mid", e.mid).put("v", e.v).put("at", e.at).put("json", e.json);
            if (e.bad != null) o.put("bad", e.bad);
            text = o.toString();
        } catch (JSONException | RuntimeException x) {
            return false;
        }
        File f = fileOf(e.mid);
        File tmp = new File(dir, e.mid + ".json.tmp");
        try (FileOutputStream out = new FileOutputStream(tmp, false); Writer w = new OutputStreamWriter(out, StandardCharsets.UTF_8)) {
            w.write(text);
            w.flush();
            out.getFD().sync();
        } catch (IOException | RuntimeException x) {
            tmp.delete();
            return false;
        }
        if (move(tmp, f)) {
            dirSync.sync(dir);
            return true;
        }
        tmp.delete();
        return false;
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
