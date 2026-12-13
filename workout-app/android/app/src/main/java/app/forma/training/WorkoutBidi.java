package app.forma.training;

/**
 * Hebrew bidi rules B1–B10 (docs/V3-WORKOUT-UX.md §4.19) for the native cards. Plain Java,
 * tested in WorkoutBidiTest.
 *
 * <ul>
 *   <li>B2: at most one isolate pair per string, never nested. The only isolate the cards add is
 *       the one around user text (B9).</li>
 *   <li>B6: action labels and everything in the rest-end alert carry no bidi controls at all
 *       ({@link #strip}).</li>
 *   <li>B9: a memo goes inside one FSI … PDI in card text ({@link #isolate}); in the alert it is
 *       dropped when it holds a sign or a Latin letter ({@link #memoForAlert}).</li>
 * </ul>
 */
final class WorkoutBidi {

    private WorkoutBidi() {}

    static final char LRM = '‎';
    static final char RLM = '‏';
    static final char ALM = '؜';
    static final char LRE = '‪';
    static final char RLE = '‫';
    static final char PDF = '‬';
    static final char LRO = '‭';
    static final char RLO = '‮';
    static final char LRI = '⁦';
    static final char RLI = '⁧';
    static final char FSI = '⁨';
    static final char PDI = '⁩';
    static final char NBSP = ' ';

    static boolean isControl(char c) {
        return c == LRM || c == RLM || c == ALM || (c >= LRE && c <= RLO) || (c >= LRI && c <= PDI);
    }

    static boolean isIsolateStart(char c) {
        return c == LRI || c == RLI || c == FSI;
    }

    /** The text without any bidi control character (B6; also the B2 fix for JS-made timer text). */
    static String strip(String s) {
        if (s == null || s.isEmpty()) return "";
        StringBuilder b = null;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (isControl(c)) {
                if (b == null) b = new StringBuilder(s.length()).append(s, 0, i);
            } else if (b != null) {
                b.append(c);
            }
        }
        return b == null ? s : b.toString();
    }

    /** User text (B9) inside one first-strong isolate; "" for blank text. */
    static String isolate(String user) {
        String t = strip(user).trim();
        return t.isEmpty() ? "" : FSI + t + PDI;
    }

    /** A plus or minus sign (any of + − - ±) or a Latin letter. */
    static boolean hasSignOrLatin(String s) {
        if (s == null) return false;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '+' || c == '-' || c == '−' || c == '±') return true;
            if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')) return true;
        }
        return false;
    }

    /** B9 in the alert (B6: no controls there): plain, or dropped ("") when it could reorder. */
    static String memoForAlert(String memo) {
        String t = strip(memo).trim();
        return t.isEmpty() || hasSignOrLatin(t) ? "" : t;
    }

    static boolean hasHebrew(String s) {
        if (s == null) return false;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c >= '֐' && c <= '׿') return true;
        }
        return false;
    }

    /** B4: a no-break space between a number and a unit that follows it ("80 ק״ג", "58 דק׳", "80 kg"). */
    static String nbspUnits(String s) {
        if (s == null || s.isEmpty()) return "";
        StringBuilder b = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == ' ' && i > 0 && Character.isDigit(s.charAt(i - 1)) && unitAt(s, i + 1)) b.append(NBSP);
            else b.append(c);
        }
        return b.toString();
    }

    private static final String[] UNITS = { "ק״ג", "kg", "lb", "ליב׳", "דק׳", "שנ׳", "min", "s" };

    private static boolean unitAt(String s, int i) {
        for (String u : UNITS) {
            if (!s.startsWith(u, i)) continue;
            int end = i + u.length();
            if (end == s.length() || !Character.isLetter(s.charAt(end))) return true;
        }
        return false;
    }

    // ---- checks (WorkoutBidiTest; cheap enough to keep beside the rules) ------------------------

    /** B2: isolate pairs, or -1 when they are nested or unbalanced. */
    static int isolatePairs(String s) {
        int depth = 0;
        int pairs = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (isIsolateStart(c)) {
                if (depth > 0) return -1;
                depth++;
            } else if (c == PDI) {
                if (depth == 0) return -1;
                depth--;
                pairs++;
            }
        }
        return depth == 0 ? pairs : -1;
    }

    /** B3: a sign right before a digit in Hebrew copy ("+30", "−15"); user text inside an isolate is exempt. */
    static boolean hasSignedNumber(String s) {
        boolean inIsolate = false;
        for (int i = 0; i + 1 < s.length(); i++) {
            char c = s.charAt(i);
            if (isIsolateStart(c)) inIsolate = true;
            else if (c == PDI) inIsolate = false;
            if (inIsolate) continue;
            boolean sign = c == '+' || c == '−' || (c == '-' && (i == 0 || !Character.isLetterOrDigit(s.charAt(i - 1))));
            if (sign && Character.isDigit(s.charAt(i + 1))) return true;
        }
        return false;
    }

    /** B5: a spaced fraction ("3 / 4"). */
    static boolean hasSpacedFraction(String s) {
        for (int i = 2; i + 2 < s.length(); i++) {
            if (s.charAt(i) == '/' && s.charAt(i - 1) == ' ' && s.charAt(i + 1) == ' ' && Character.isDigit(s.charAt(i - 2)) && Character.isDigit(s.charAt(i + 2))) return true;
        }
        return false;
    }

    /** B10: a right arrow in Hebrew copy. */
    static boolean hasRightArrow(String s) {
        return s.indexOf('→') >= 0;
    }

    static boolean hasControl(String s) {
        for (int i = 0; i < s.length(); i++) if (isControl(s.charAt(i))) return true;
        return false;
    }
}
