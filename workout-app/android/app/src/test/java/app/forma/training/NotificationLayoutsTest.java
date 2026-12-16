package app.forma.training;

import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

/**
 * Every notification layout (res/layout/notif_*.xml and what they include) uses only the classes
 * RemoteViews inflates (developer.android.com/reference/android/widget/RemoteViews: the classes
 * annotated {@code @RemoteView}, not their descendants). Anything else, a plain {@code View}
 * spacer included, fails to inflate in the shade: the system drops the notification and crashes
 * the app with "Bad notification posted ... Class not allowed to be inflated".
 */
public class NotificationLayoutsTest {

    /** RemoteViews' classes up to API 30 (minSdk), plus the layout-only tags the inflater handles. */
    static final Set<String> ALLOWED = new HashSet<>(Arrays.asList(
        "AdapterViewFlipper", "FrameLayout", "GridLayout", "GridView", "LinearLayout", "ListView",
        "RelativeLayout", "StackView", "ViewFlipper", "AnalogClock", "Button", "Chronometer",
        "ImageButton", "ImageView", "ProgressBar", "TextClock", "TextView", "ViewStub",
        "include", "merge"
    ));

    static File layoutDir() {
        for (String p : new String[] { "src/main/res/layout", "app/src/main/res/layout" }) {
            File f = new File(p);
            if (f.isDirectory()) return f;
        }
        fail("res/layout not found from " + new File(".").getAbsolutePath());
        return null;
    }

    static void collect(Element e, String file, List<String> bad, Set<String> includes) {
        String tag = e.getTagName();
        if (!ALLOWED.contains(tag)) bad.add(file + ": <" + tag + (e.hasAttribute("android:id") ? " " + e.getAttribute("android:id") : "") + ">");
        if ("include".equals(tag)) {
            String l = e.getAttribute("layout");
            if (l.startsWith("@layout/")) includes.add(l.substring("@layout/".length()));
        }
        NodeList kids = e.getChildNodes();
        for (int i = 0; i < kids.getLength(); i++) {
            Node n = kids.item(i);
            if (n instanceof Element) collect((Element) n, file, bad, includes);
        }
    }

    /** DONE's check (WorkoutNotifications.bindHero): an ImageView in both CLASSIC views, gone unless DONE sets it. */
    @Test
    public void theClassicViewsHoldTheDoneCheckGoneByDefault() throws Exception {
        DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
        for (String name : new String[] { "notif_workout_expanded", "notif_workout_collapsed" }) {
            Document doc = dbf.newDocumentBuilder().parse(new File(layoutDir(), name + ".xml"));
            NodeList images = doc.getElementsByTagName("ImageView");
            Element icon = null;
            for (int i = 0; i < images.getLength(); i++) {
                Element e = (Element) images.item(i);
                if ("@+id/ws_hero_icon".equals(e.getAttribute("android:id"))) icon = e;
            }
            assertTrue(name + ": ws_hero_icon", icon != null);
            assertTrue(name + ": the check is gone by default (the rest timer and the live activity never show it)", "gone".equals(icon.getAttribute("android:visibility")));
            assertTrue(name + ": the check is drawn in card ink", "@drawable/ic_ws_hero_check".equals(icon.getAttribute("android:src")));
            Node box = icon.getParentNode();
            assertTrue(name + ": inside the hero box", box instanceof Element && "@+id/ws_hero_box".equals(((Element) box).getAttribute("android:id")));
        }
    }

    @Test
    public void notificationLayoutsUseOnlyRemoteViewsClasses() throws Exception {
        File dir = layoutDir();
        List<String> queue = new ArrayList<>();
        File[] files = dir.listFiles((d, n) -> n.startsWith("notif_") && n.endsWith(".xml"));
        assertTrue("no notif_*.xml layouts", files != null && files.length >= 4);
        for (File f : files) queue.add(f.getName().replace(".xml", ""));
        Set<String> seen = new HashSet<>();
        List<String> bad = new ArrayList<>();
        DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
        while (!queue.isEmpty()) {
            String name = queue.remove(0);
            if (!seen.add(name)) continue;
            File f = new File(dir, name + ".xml");
            assertTrue("missing layout " + name, f.isFile());
            Document doc = dbf.newDocumentBuilder().parse(f);
            Set<String> includes = new HashSet<>();
            collect(doc.getDocumentElement(), f.getName(), bad, includes);
            queue.addAll(includes);
        }
        assertTrue("not inflatable by RemoteViews: " + bad, bad.isEmpty());
    }

    static Element byId(Document doc, String id) {
        NodeList all = doc.getElementsByTagName("*");
        for (int i = 0; i < all.getLength(); i++) {
            Element e = (Element) all.item(i);
            if (("@+id/" + id).equals(e.getAttribute("android:id"))) return e;
        }
        return null;
    }

    static float dp(Element e, String attr) {
        String v = e.getAttribute(attr);
        if (v.isEmpty()) return 0f;
        assertTrue(attr + " in dp: " + v, v.endsWith("dp"));
        return Float.parseFloat(v.substring(0, v.length() - 2));
    }

    /**
     * s21 (owner directive 1): the collapsed row keeps a title of at least 84 dp at a 360 dp
     * screen beside a pill of 96 to 116 dp that fills the 48 dp. The row is about 220 dp wide there
     * (run 48377454917: 30 dp title + 71 dp hero + 96 dp pill + 22 dp of padding and gaps), so the
     * hero cannot share the title's line: it stands over the title in one start column, and the
     * hero and the title (28 dp time, a 19.1 dp Hebrew line, the overlap) fit in 48 dp.
     */
    @Test
    public void theCollapsedRowStacksTheHeroOverTheTitleBesideABigPill() throws Exception {
        Document doc = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(new File(layoutDir(), "notif_workout_collapsed.xml"));
        Element root = doc.getDocumentElement();
        assertTrue("48 dp", "48dp".equals(root.getAttribute("android:layout_height")));
        Element hero = byId(doc, "ws_hero_box");
        Element title = byId(doc, "ws_title");
        Element pill = byId(doc, "ws_pill_box");
        Element label = byId(doc, "ws_pill");
        assertTrue(hero != null && title != null && pill != null && label != null);
        Element column = (Element) hero.getParentNode();
        assertTrue("the hero and the title share the start column", column == title.getParentNode() && "vertical".equals(column.getAttribute("android:orientation")));
        assertTrue("the hero stands over the title", hero.compareDocumentPosition(title) == Node.DOCUMENT_POSITION_FOLLOWING);
        assertTrue("the start column takes the width", "1".equals(column.getAttribute("android:layout_weight")) && column.getParentNode() == root);
        assertTrue("no second text line in the row", byId(doc, "ws_line") == null && byId(doc, "ws_line_chrono") == null);
        assertTrue("the pill fills the row", "48dp".equals(pill.getAttribute("android:layout_height")) && pill.getParentNode() == root);
        assertTrue("the pill is at least 96 dp wide", dp(pill, "android:minWidth") >= 96f);
        assertTrue("16 dp label", "16dp".equals(label.getAttribute("android:textSize")));
        float pillMax = dp(label, "android:maxWidth");
        assertTrue("the pill's label is capped", pillMax >= 96f);
        float row360 = 220f; // measured on API 36 at 360 dp
        float title360 = row360 - dp(root, "android:paddingStart") - dp(root, "android:paddingEnd") - dp(pill, "android:layout_marginStart") - pillMax;
        assertTrue("the title keeps 84 dp at 360 dp beside the widest pill (" + title360 + ")", title360 >= 84f);
        // vertical: a 28 dp time (1.172 em without font padding) over a 14 dp Hebrew line (1.362 em with the fallback's line spacing)
        float heroLine = 28f * 1.172f;
        float titleLine = 14f * 1.362f;
        float column48 = heroLine + titleLine + dp(title, "android:layout_marginTop");
        assertTrue("hero and title fit the 48 dp (" + column48 + ")", column48 <= 47.5f);
        assertTrue("the overlap stays inside the digits' empty descent (0.244 em of 28 dp)", -dp(title, "android:layout_marginTop") <= 28f * 0.244f);
        assertTrue("28 dp hero", "28dp".equals(byId(doc, "ws_hero_chrono").getAttribute("android:textSize")));
        assertTrue("14 dp title", "14dp".equals(title.getAttribute("android:textSize")) && "true".equals(title.getAttribute("android:singleLine")));
    }

    /**
     * 3.2.0 (requests §9, D57, D63): the rest's length ("/ 02:00") stands under the expanded count, not
     * beside it (beside the digits the title kept about 50 dp at 360 dp). It is gone by default (the
     * rest timer's paused card, the live activity, every GO), sits in the hero box with the
     * chronometer in one vertical column, and overlaps the digits' empty descent, so the hero column
     * (56 dp digits + the 15 dp line − the overlap) stays within the title column's height and the
     * card within 252 dp. The collapsed row has no room for it.
     */
    @Test
    public void theRestsLengthStandsUnderTheExpandedCount() throws Exception {
        Document doc = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(new File(layoutDir(), "notif_workout_expanded.xml"));
        Element total = byId(doc, "ws_hero_total");
        Element chrono = byId(doc, "ws_hero_chrono");
        assertTrue(total != null && chrono != null);
        assertTrue("gone by default", "gone".equals(total.getAttribute("android:visibility")));
        Element column = (Element) total.getParentNode();
        assertTrue("one column with the count", column == chrono.getParentNode() && "vertical".equals(column.getAttribute("android:orientation")));
        assertTrue("under the count", chrono.compareDocumentPosition(total) == Node.DOCUMENT_POSITION_FOLLOWING);
        assertTrue("inside the hero box", "@+id/ws_hero_box".equals(((Element) column.getParentNode()).getAttribute("android:id")));
        assertTrue("digits read left to right", "ltr".equals(total.getAttribute("android:textDirection")) && "true".equals(total.getAttribute("android:singleLine")));
        float overlap = -dp(total, "android:layout_marginTop");
        assertTrue("the overlap stays inside the digits' empty descent (0.244 em of the 36 dp floor)", overlap > 0f && overlap <= WorkoutCopy.HERO_FLOOR_DP * 0.244f);
        float heroColumn = WorkoutNotifications.EXPANDED_TIME_DP * 1.172f + dp(total, "android:textSize") * 1.172f - overlap;
        // the rest of the card: padding 12 + 16, the 64 dp button and its 12 dp gap, the 56 dp row and its 8 dp gap
        Element root = doc.getDocumentElement();
        float chrome = dp(root, "android:paddingTop") + dp(root, "android:paddingBottom") + dp(byId(doc, "ws_btn1"), "android:layout_marginTop")
            + dp(byId(doc, "ws_btn1"), "android:layout_height") + dp(byId(doc, "ws_row2"), "android:layout_marginTop") + dp(byId(doc, "ws_row2"), "android:layout_height");
        for (float sc : new float[] { 1f, WorkoutNotifications.MAX_TEXT_SCALE }) {
            // the title column: two 18 dp Hebrew lines and the 15 dp text line (1.362 em with the fallback's spacing) and its 2 dp gap
            float titleColumn = 2 * 18f * sc * 1.362f + 2f + 15f * sc * 1.362f;
            float card = chrome + Math.max(heroColumn, titleColumn);
            assertTrue("× " + sc + ": the card (" + card + " dp) stays within 252 dp", card <= 252f);
        }
        assertTrue("the collapsed row has no length", byId(DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(new File(layoutDir(), "notif_workout_collapsed.xml")), "ws_hero_total") == null);
    }

    /**
     * Bold label text averages at most this many em a character: DejaVu Sans Bold measured 0.53 to
     * 0.55 em on "עוד 30 שנ׳", "סט 2: רק 5" and "Set 2: only 5" (Android's Hebrew and Latin faces are
     * narrower), so the check errs on the cut side.
     */
    static final float LABEL_EM = 0.56f;

    static float labelDp(String label, float sizeDp) {
        return label.codePointCount(0, label.length()) * LABEL_EM * sizeDp;
    }

    /**
     * 3.0.1 (§4.4, the owner's screenshot): the REST card's two secondary buttons share the row
     * ("עוד 30 שנ׳" beside "סט 2: רק 5"), and at 360 dp the 10 dp label padding cut the geresh. Each
     * label now shrinks from 17 dp to at least 12 dp before anything is cut, with 6 dp padding, and the
     * Hebrew pair shows whole at the full 17 dp.
     */
    @Test
    public void theSecondaryLabelsShowWholeAt360Dp() throws Exception {
        Document doc = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(new File(layoutDir(), "notif_workout_expanded.xml"));
        float gap = dp(byId(doc, "ws_gap2"), "android:layout_width");
        float content360 = 360f - WorkoutCopy.EXPANDED_MARGINS_DP; // the custom view's content at 360 dp (API 36: 228 dp)
        float text = 0f;
        for (String id : new String[] { "ws_btn2_label", "ws_btn3_label" }) {
            Element label = byId(doc, id);
            assertTrue(id, label != null);
            assertTrue(id + ": shrinks before it is cut", "uniform".equals(label.getAttribute("android:autoSizeTextType")));
            assertTrue(id + ": 17 dp at most", dp(label, "android:autoSizeMaxTextSize") == 17f && "17dp".equals(label.getAttribute("android:textSize")));
            assertTrue(id + ": 12 dp at least", dp(label, "android:autoSizeMinTextSize") >= 12f);
            assertTrue(id + ": one line (singleLine defeats the auto size)", "1".equals(label.getAttribute("android:maxLines")) && label.getAttribute("android:singleLine").isEmpty());
            float w = (content360 - gap) / 2f - dp(label, "android:paddingStart") - dp(label, "android:paddingEnd");
            text = text == 0f ? w : Math.min(text, w);
        }
        float min = dp(byId(doc, "ws_btn2_label"), "android:autoSizeMinTextSize");
        WorkoutCopy.Strings he = WorkoutBidiTest.HE;
        WorkoutCopy.Strings en = WorkoutBidiTest.EN;
        WorkoutCopy.Strings fr = WorkoutBidiTest.FR;
        // whole at full size: the owner's pair
        for (String l : new String[] { he.get("ws_action_more"), he.get("ws_action_reps", 2, 5) }) {
            assertTrue("\"" + l + "\" at 17 dp in " + text + " dp", labelDp(l, 17f) <= text);
        }
        // whole at the smallest size: every REST pair of a set 1-9 with up to 99 reps, both languages,
        // and the other secondary labels (log fewer, the intro's weight steps, the rest timer's)
        java.util.List<String> labels = new java.util.ArrayList<>();
        for (WorkoutCopy.Strings s : new WorkoutCopy.Strings[] { he, en, fr }) {
            labels.add(s.get("ws_action_more"));
            labels.add(s.get("ws_action_reps", 9, 99));
            labels.add(s.plural("ws_action_log_fewer", 99, 99));
            labels.add(s.get("ws_action_weight", "102.5"));
            labels.add(s.get("ws_action_weight_lb", "227.5"));
            labels.add(s.get("rt_action_more"));
            labels.add(s.get("rt_action_less"));
            labels.add(s.get("rt_action_end")); // the rest timer's second row (3.2.0: French is the longest)
        }
        for (String l : labels) assertTrue("\"" + l + "\" at " + min + " dp in " + text + " dp", labelDp(l, min) <= text);
    }
}
