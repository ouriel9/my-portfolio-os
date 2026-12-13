package app.forma.training.health

/**
 * The pure parts of the Health Connect plugin (V3-SPEC §7.5), kept free of Android and of the
 * client library so JVM unit tests cover them (HealthConnectRulesTest).
 */
object HealthConnectRules {

    /** Garmin Connect's package: the only data origin Spotter reads (V3-SPEC §7.5 "Flow"). */
    const val GARMIN_ORIGIN = "com.garmin.android.apps.connectmobile"

    /** The Health Connect app on Android 13 and lower (a framework module from Android 14). */
    const val PROVIDER_PACKAGE = "com.google.android.apps.healthdata"

    /** Android 14 (API 34): Health Connect is part of the system. */
    const val BUILT_IN_SDK = 34

    /** `HealthConnectClient.SDK_*` values (connect-client 1.1.0). */
    const val SDK_UNAVAILABLE = 1
    const val SDK_UNAVAILABLE_PROVIDER_UPDATE_REQUIRED = 2
    const val SDK_AVAILABLE = 3

    /**
     * Every permission Spotter may ask for, read only, by the short name the JS side uses
     * (src/native/healthConnect.ts `HcPermission`). These strings are what the manifest declares;
     * HealthConnectRulesTest checks them against the client library's own constants.
     */
    val PERMISSIONS: Map<String, String> = linkedMapOf(
        "exercise" to "android.permission.health.READ_EXERCISE",
        "heartRate" to "android.permission.health.READ_HEART_RATE",
        "totalCalories" to "android.permission.health.READ_TOTAL_CALORIES_BURNED",
        "activeCalories" to "android.permission.health.READ_ACTIVE_CALORIES_BURNED",
        "distance" to "android.permission.health.READ_DISTANCE",
        "speed" to "android.permission.health.READ_SPEED",
        "restingHeartRate" to "android.permission.health.READ_RESTING_HEART_RATE",
        "history" to "android.permission.health.READ_HEALTH_DATA_HISTORY",
    )

    /** The permissions to request: all the record reads, and the history read when the provider offers it. */
    fun requested(historyAvailable: Boolean): Set<String> =
        PERMISSIONS.filterKeys { it != "history" || historyAvailable }.values.toCollection(LinkedHashSet())

    /** Short names of the granted permissions Spotter knows, in a stable order. */
    fun grantedNames(granted: Set<String>): List<String> = PERMISSIONS.filterValues { it in granted }.keys.toList()

    /** The SDK status as the JS side names it. */
    fun sdkStatusName(status: Int): String = when (status) {
        SDK_AVAILABLE -> "available"
        SDK_UNAVAILABLE_PROVIDER_UPDATE_REQUIRED -> "update-required"
        else -> "unavailable"
    }

    /** One heart-rate reading, epoch ms and beats per minute. */
    data class Sample(val t: Long, val bpm: Long)

    /**
     * The readings of every heart-rate record in a range, flattened: inside [start, end], plausible
     * values only (25–250 bpm), sorted by time, one reading per millisecond (the later record wins).
     */
    fun flattenHeartRate(records: List<List<Sample>>, start: Long, end: Long): List<Sample> {
        val byTime = java.util.TreeMap<Long, Long>()
        for (r in records) for (s in r) {
            if (s.t < start || s.t > end || s.bpm < 25 || s.bpm > 250) continue
            byTime[s.t] = s.bpm
        }
        return byTime.map { (t, bpm) -> Sample(t, bpm) }
    }

    /** A plausible resting heart rate, bpm (the profile's own bounds, src/features/settings/profile.ts). */
    const val REST_MIN = 25L
    const val REST_MAX = 120L

    /** How far from a session a resting reading may lie: Garmin writes one a day. */
    const val REST_WINDOW_MS = 7L * 24 * 60 * 60 * 1000

    /**
     * The resting heart rate for a session that starts at [at]: the plausible reading nearest to it
     * within [windowMs] (the day's own when Garmin wrote it), or null.
     */
    fun nearestResting(readings: List<Sample>, at: Long, windowMs: Long = REST_WINDOW_MS): Long? =
        readings
            .filter { it.bpm in REST_MIN..REST_MAX && Math.abs(it.t - at) <= windowMs }
            .minByOrNull { Math.abs(it.t - at) }
            ?.bpm

    /**
     * Whether an error from getChanges means the token can no longer be used (expired, or unknown
     * after Health Connect was cleared): the JS side then re-reads by time range (V3-SPEC §7.5).
     */
    fun isTokenError(e: Throwable): Boolean {
        val m = (e.message ?: "").lowercase()
        return (e is IllegalArgumentException || e is IllegalStateException) && ("token" in m || "expired" in m)
    }

    /** The JS error code for a failed Health Connect call. */
    fun errorCode(e: Throwable): String {
        val m = (e.message ?: "").lowercase()
        return when {
            e is SecurityException -> "PERMISSION"
            "quota" in m || "rate limit" in m || "ratelimit" in m -> "RATE_LIMITED"
            e is java.io.IOException || e.javaClass.name == "android.os.RemoteException" -> "IO"
            else -> "FAILED"
        }
    }
}
