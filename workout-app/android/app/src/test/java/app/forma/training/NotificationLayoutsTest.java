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
}
