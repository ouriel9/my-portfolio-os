package app.forma.training.health

import android.content.ActivityNotFoundException
import android.content.Intent
import android.content.pm.PackageManager
import android.net.Uri
import android.os.Build
import androidx.activity.result.ActivityResult
import androidx.health.connect.client.HealthConnectClient
import androidx.health.connect.client.HealthConnectFeatures
import androidx.health.connect.client.PermissionController
import androidx.health.connect.client.aggregate.AggregateMetric
import androidx.health.connect.client.changes.DeletionChange
import androidx.health.connect.client.changes.UpsertionChange
import androidx.health.connect.client.records.ActiveCaloriesBurnedRecord
import androidx.health.connect.client.records.DistanceRecord
import androidx.health.connect.client.records.ExerciseSessionRecord
import androidx.health.connect.client.records.HeartRateRecord
import androidx.health.connect.client.records.RestingHeartRateRecord
import androidx.health.connect.client.records.SpeedRecord
import androidx.health.connect.client.records.TotalCaloriesBurnedRecord
import androidx.health.connect.client.records.metadata.DataOrigin
import androidx.health.connect.client.request.AggregateRequest
import androidx.health.connect.client.request.ChangesTokenRequest
import androidx.health.connect.client.request.ReadRecordsRequest
import androidx.health.connect.client.time.TimeRangeFilter
import com.getcapacitor.JSArray
import com.getcapacitor.JSObject
import com.getcapacitor.Plugin
import com.getcapacitor.PluginCall
import com.getcapacitor.PluginMethod
import com.getcapacitor.annotation.ActivityCallback
import com.getcapacitor.annotation.CapacitorPlugin
import java.time.Instant
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch

/**
 * Health Connect, read only (V3-SPEC §7.5; docs/V3-CONTRACTS.md "Garmin 2a"). JS:
 * registerPlugin('HealthConnect') in src/native/healthConnect.ts, which documents every method.
 *
 * It reads only what Garmin Connect wrote (data origin [HealthConnectRules.GARMIN_ORIGIN]): exercise
 * sessions, their heart rate, the resting heart rate of the day, total and active calories, distance
 * and speed. It never writes. The import pipeline (dedupe, mapping, the cursor) is JS; this class only
 * answers reads, one page at a time, so a long backfill never holds a large response in one bridge
 * message.
 *
 * Each call runs on a coroutine (the client is a suspend API) and resolves or rejects exactly once.
 * Reject codes: UNAVAILABLE (no Health Connect, or it needs an update), PERMISSION, RATE_LIMITED, IO,
 * FAILED, INVALID_ARGUMENT.
 */
@CapacitorPlugin(name = "HealthConnect")
class HealthConnectPlugin : Plugin() {

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    /** The permission request in flight (the contract parses its result). */
    private val permissionContract by lazy { PermissionController.createRequestPermissionResultContract() }

    private val garmin = setOf(DataOrigin(HealthConnectRules.GARMIN_ORIGIN))

    override fun handleOnDestroy() {
        scope.cancel()
        super.handleOnDestroy()
    }

    private fun sdkStatus(): Int = try {
        HealthConnectClient.getSdkStatus(context)
    } catch (e: Exception) {
        HealthConnectRules.SDK_UNAVAILABLE
    }

    private fun client(call: PluginCall): HealthConnectClient? {
        if (sdkStatus() != HealthConnectRules.SDK_AVAILABLE) {
            call.reject("Health Connect is not available", "UNAVAILABLE")
            return null
        }
        return try {
            HealthConnectClient.getOrCreate(context)
        } catch (e: Exception) {
            call.reject("Health Connect is not available", "UNAVAILABLE", e)
            null
        }
    }

    /** Runs [block] on the plugin scope; any exception rejects the call with its code. */
    private fun run(call: PluginCall, block: suspend () -> Unit) {
        scope.launch {
            try {
                block()
            } catch (e: Throwable) {
                call.reject(e.message ?: "Health Connect call failed", HealthConnectRules.errorCode(e), e as? Exception)
            }
        }
    }

    private fun isInstalled(pkg: String): Boolean = try {
        @Suppress("DEPRECATION")
        context.packageManager.getPackageInfo(pkg, 0)
        true
    } catch (e: PackageManager.NameNotFoundException) {
        false
    }

    private fun historyAvailable(client: HealthConnectClient): Boolean = try {
        client.features.getFeatureStatus(HealthConnectFeatures.FEATURE_READ_HEALTH_DATA_HISTORY) ==
            HealthConnectFeatures.FEATURE_STATUS_AVAILABLE
    } catch (e: Exception) {
        false
    }

    /**
     * { sdk: 'available' | 'update-required' | 'unavailable', androidSdk, builtIn, providerInstalled,
     *   garminInstalled, historyAvailable, granted: string[] }
     */
    @PluginMethod
    fun getStatus(call: PluginCall) {
        scope.launch {
            val status = sdkStatus()
            val r = JSObject()
            r.put("sdk", HealthConnectRules.sdkStatusName(status))
            r.put("androidSdk", Build.VERSION.SDK_INT)
            r.put("builtIn", Build.VERSION.SDK_INT >= HealthConnectRules.BUILT_IN_SDK)
            r.put("providerInstalled", Build.VERSION.SDK_INT >= HealthConnectRules.BUILT_IN_SDK || isInstalled(HealthConnectRules.PROVIDER_PACKAGE))
            r.put("garminInstalled", isInstalled(HealthConnectRules.GARMIN_ORIGIN))
            var granted = emptyList<String>()
            var history = false
            if (status == HealthConnectRules.SDK_AVAILABLE) {
                try {
                    val client = HealthConnectClient.getOrCreate(context)
                    granted = HealthConnectRules.grantedNames(client.permissionController.getGrantedPermissions())
                    history = historyAvailable(client)
                } catch (e: Exception) {
                    r.put("error", HealthConnectRules.errorCode(e))
                }
            }
            r.put("historyAvailable", history)
            r.put("granted", JSArray(granted))
            call.resolve(r)
        }
    }

    /** Opens Health Connect's permission screen for every read Spotter uses. Resolves { granted }. */
    @PluginMethod
    fun requestAccess(call: PluginCall) {
        val client = client(call) ?: return
        val wantHistory = call.getBoolean("history", true) == true
        val permissions = HealthConnectRules.requested(wantHistory && historyAvailable(client))
        val intent = try {
            permissionContract.createIntent(context, permissions)
        } catch (e: Exception) {
            call.reject("The permission screen could not be opened", "UNAVAILABLE", e)
            return
        }
        try {
            startActivityForResult(call, intent, "onPermissionsResult")
        } catch (e: ActivityNotFoundException) {
            call.reject("The permission screen could not be opened", "UNAVAILABLE", e)
        }
    }

    @ActivityCallback
    private fun onPermissionsResult(call: PluginCall?, result: ActivityResult) {
        if (call == null) return
        // startActivityForResult saved the call on the bridge; this is its only answer.
        bridge.releaseCall(call)
        run(call) {
            // Read the grants back rather than trusting the result intent: a partial grant, or one the
            // lifter changed earlier, is reported the same way.
            val granted = HealthConnectClient.getOrCreate(context).permissionController.getGrantedPermissions()
            val r = JSObject()
            r.put("granted", JSArray(HealthConnectRules.grantedNames(granted)))
            call.resolve(r)
        }
    }

    /**
     * open({ target: 'settings' | 'store' | 'garmin' }): Health Connect's settings, its Play listing
     * (install or update on Android 13 and lower), or the Garmin Connect app. Resolves { opened }.
     */
    @PluginMethod
    fun open(call: PluginCall) {
        val target = call.getString("target") ?: "settings"
        val intents = when (target) {
            "store" -> listOf(
                Intent(Intent.ACTION_VIEW, Uri.parse("market://details?id=${HealthConnectRules.PROVIDER_PACKAGE}&url=healthconnect%3A%2F%2Fonboarding"))
                    .setPackage("com.android.vending"),
                Intent(Intent.ACTION_VIEW, Uri.parse("https://play.google.com/store/apps/details?id=${HealthConnectRules.PROVIDER_PACKAGE}")),
            )
            "garmin" -> listOfNotNull(context.packageManager.getLaunchIntentForPackage(HealthConnectRules.GARMIN_ORIGIN))
            else -> listOf(
                Intent(HealthConnectClient.ACTION_HEALTH_CONNECT_SETTINGS),
                Intent(Intent.ACTION_VIEW, Uri.parse("market://details?id=${HealthConnectRules.PROVIDER_PACKAGE}")),
            )
        }
        for (intent in intents) {
            try {
                intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                activity.startActivity(intent)
                call.resolve(JSObject().put("opened", true))
                return
            } catch (e: Exception) {
                // Try the next one.
            }
        }
        call.resolve(JSObject().put("opened", false))
    }

    /** A changes token for Garmin's exercise sessions. Resolves { token }. */
    @PluginMethod
    fun getChangesToken(call: PluginCall) {
        val client = client(call) ?: return
        run(call) {
            val token = client.getChangesToken(ChangesTokenRequest(setOf(ExerciseSessionRecord::class), garmin))
            call.resolve(JSObject().put("token", token))
        }
    }

    /**
     * One page of changes since `token`: { upserts: Session[], deletions: string[], nextToken, hasMore,
     * expired }. An expired or unknown token resolves with expired: true (the JS side re-reads by
     * time range and takes a fresh token, V3-SPEC §7.5).
     */
    @PluginMethod
    fun getChanges(call: PluginCall) {
        val token = call.getString("token")
        if (token.isNullOrEmpty()) {
            call.reject("token is required", "INVALID_ARGUMENT")
            return
        }
        val client = client(call) ?: return
        scope.launch {
            val r = JSObject()
            try {
                val res = client.getChanges(token)
                if (res.changesTokenExpired) {
                    call.resolve(expired())
                    return@launch
                }
                val upserts = JSArray()
                val deletions = JSArray()
                for (c in res.changes) {
                    when (c) {
                        is UpsertionChange -> (c.record as? ExerciseSessionRecord)?.let {
                            if (it.metadata.dataOrigin.packageName == HealthConnectRules.GARMIN_ORIGIN) upserts.put(sessionJson(it))
                        }
                        is DeletionChange -> deletions.put(c.recordId)
                    }
                }
                r.put("upserts", upserts)
                r.put("deletions", deletions)
                r.put("nextToken", res.nextChangesToken)
                r.put("hasMore", res.hasMore)
                r.put("expired", false)
                call.resolve(r)
            } catch (e: Throwable) {
                if (HealthConnectRules.isTokenError(e)) call.resolve(expired())
                else call.reject(e.message ?: "getChanges failed", HealthConnectRules.errorCode(e), e as? Exception)
            }
        }
    }

    private fun expired(): JSObject {
        val r = JSObject()
        r.put("upserts", JSArray())
        r.put("deletions", JSArray())
        r.put("hasMore", false)
        r.put("expired", true)
        return r
    }

    /**
     * Garmin's exercise sessions that overlap [start, end] (epoch ms), oldest first, one page:
     * { sessions: Session[], pageToken? }.
     */
    @PluginMethod
    fun readSessions(call: PluginCall) {
        val start = call.getLong("start")
        val end = call.getLong("end")
        if (start == null || end == null || end <= start) {
            call.reject("start and end are required", "INVALID_ARGUMENT")
            return
        }
        val pageToken = call.getString("pageToken")?.takeIf { it.isNotEmpty() }
        val client = client(call) ?: return
        run(call) {
            val res = client.readRecords(
                ReadRecordsRequest(
                    ExerciseSessionRecord::class,
                    TimeRangeFilter.between(Instant.ofEpochMilli(start), Instant.ofEpochMilli(end)),
                    garmin,
                    true,
                    PAGE_SIZE,
                    pageToken,
                ),
            )
            val sessions = JSArray()
            for (s in res.records) sessions.put(sessionJson(s))
            val r = JSObject()
            r.put("sessions", sessions)
            res.pageToken?.takeIf { it.isNotEmpty() }?.let { r.put("pageToken", it) }
            call.resolve(r)
        }
    }

    /**
     * Garmin's heart rate, calories, distance and average speed in [start, end] (one exercise
     * session), and its resting heart rate nearest the session (within 7 days):
     * { hr: { t: number[], bpm: number[] }, kcalTotal?, kcalActive?, distanceM?, speedMps?, restingBpm? }.
     * A metric whose permission is not granted is left out (the aggregate would throw).
     */
    @PluginMethod
    fun readDetails(call: PluginCall) {
        val start = call.getLong("start")
        val end = call.getLong("end")
        if (start == null || end == null || end <= start) {
            call.reject("start and end are required", "INVALID_ARGUMENT")
            return
        }
        val client = client(call) ?: return
        run(call) {
            val granted = client.permissionController.getGrantedPermissions()
            val range = TimeRangeFilter.between(Instant.ofEpochMilli(start), Instant.ofEpochMilli(end))
            val r = JSObject()

            val t = JSArray()
            val bpm = JSArray()
            if (HealthConnectRules.PERMISSIONS.getValue("heartRate") in granted) {
                val records = ArrayList<List<HealthConnectRules.Sample>>()
                var token: String? = null
                var pages = 0
                do {
                    val res = client.readRecords(ReadRecordsRequest(HeartRateRecord::class, range, garmin, true, HR_PAGE_SIZE, token))
                    for (rec in res.records) records.add(rec.samples.map { HealthConnectRules.Sample(it.time.toEpochMilli(), it.beatsPerMinute) })
                    token = res.pageToken?.takeIf { it.isNotEmpty() }
                    pages++
                } while (token != null && pages < MAX_HR_PAGES)
                for (s in HealthConnectRules.flattenHeartRate(records, start, end)) {
                    t.put(s.t)
                    bpm.put(s.bpm)
                }
            }
            r.put("hr", JSObject().put("t", t).put("bpm", bpm))

            if (HealthConnectRules.PERMISSIONS.getValue("restingHeartRate") in granted) {
                val around = TimeRangeFilter.between(
                    Instant.ofEpochMilli(start - HealthConnectRules.REST_WINDOW_MS),
                    Instant.ofEpochMilli(end + HealthConnectRules.REST_WINDOW_MS),
                )
                val res = client.readRecords(ReadRecordsRequest(RestingHeartRateRecord::class, around, garmin, true, REST_PAGE_SIZE, null))
                val readings = res.records.map { HealthConnectRules.Sample(it.time.toEpochMilli(), it.beatsPerMinute) }
                HealthConnectRules.nearestResting(readings, start)?.let { r.put("restingBpm", it) }
            }

            val metrics = HashSet<AggregateMetric<*>>()
            if (HealthConnectRules.PERMISSIONS.getValue("totalCalories") in granted) metrics.add(TotalCaloriesBurnedRecord.ENERGY_TOTAL)
            if (HealthConnectRules.PERMISSIONS.getValue("activeCalories") in granted) metrics.add(ActiveCaloriesBurnedRecord.ACTIVE_CALORIES_TOTAL)
            if (HealthConnectRules.PERMISSIONS.getValue("distance") in granted) metrics.add(DistanceRecord.DISTANCE_TOTAL)
            if (HealthConnectRules.PERMISSIONS.getValue("speed") in granted) metrics.add(SpeedRecord.SPEED_AVG)
            if (metrics.isNotEmpty()) {
                val agg = client.aggregate(AggregateRequest(metrics, range, garmin))
                agg[TotalCaloriesBurnedRecord.ENERGY_TOTAL]?.let { r.put("kcalTotal", it.inKilocalories) }
                agg[ActiveCaloriesBurnedRecord.ACTIVE_CALORIES_TOTAL]?.let { r.put("kcalActive", it.inKilocalories) }
                agg[DistanceRecord.DISTANCE_TOTAL]?.let { r.put("distanceM", it.inMeters) }
                agg[SpeedRecord.SPEED_AVG]?.let { r.put("speedMps", it.inMetersPerSecond) }
            }
            call.resolve(r)
        }
    }

    private fun sessionJson(s: ExerciseSessionRecord): JSObject {
        val o = JSObject()
        o.put("id", s.metadata.id)
        o.put("start", s.startTime.toEpochMilli())
        o.put("end", s.endTime.toEpochMilli())
        o.put("type", s.exerciseType)
        s.title?.let { o.put("title", it) }
        o.put("origin", s.metadata.dataOrigin.packageName)
        o.put("modified", s.metadata.lastModifiedTime.toEpochMilli())
        s.startZoneOffset?.let { o.put("zoneOffsetSec", it.totalSeconds) }
        val segments = JSArray()
        for (seg in s.segments) {
            segments.put(
                JSObject()
                    .put("start", seg.startTime.toEpochMilli())
                    .put("end", seg.endTime.toEpochMilli())
                    .put("type", seg.segmentType),
            )
        }
        o.put("segments", segments)
        o.put("laps", s.laps.size)
        return o
    }

    private companion object {
        /** Sessions per page (the client's default is 1000; smaller pages keep each bridge message small). */
        const val PAGE_SIZE = 100
        /**
         * Heart-rate records per page: the client's default. How Garmin splits a session's heart rate
         * into records is not known [device]; at one reading per record a 100-record page would end a
         * 1 Hz series after 83 minutes (50 pages). The readings go back to JS in one message either way.
         */
        const val HR_PAGE_SIZE = 1000
        /** Heart-rate pages per session: 50 000 records, over 13 hours even at one reading each. */
        const val MAX_HR_PAGES = 50
        /** Resting heart-rate records in the two weeks around a session: one a day, so one page. */
        const val REST_PAGE_SIZE = 100
    }
}
