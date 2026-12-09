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
}
