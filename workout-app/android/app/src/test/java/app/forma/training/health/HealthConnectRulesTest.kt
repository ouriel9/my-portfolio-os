package app.forma.training.health

import androidx.health.connect.client.HealthConnectClient
import androidx.health.connect.client.permission.HealthPermission
import androidx.health.connect.client.records.ActiveCaloriesBurnedRecord
import androidx.health.connect.client.records.DistanceRecord
import androidx.health.connect.client.records.ExerciseSessionRecord
import androidx.health.connect.client.records.HeartRateRecord
import androidx.health.connect.client.records.RestingHeartRateRecord
import androidx.health.connect.client.records.SpeedRecord
import androidx.health.connect.client.records.TotalCaloriesBurnedRecord
import java.io.File
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class HealthConnectRulesTest {

    @Test
    fun permissionStringsMatchTheClientLibrary() {
        val p = HealthConnectRules.PERMISSIONS
        assertEquals(HealthPermission.getReadPermission(ExerciseSessionRecord::class), p["exercise"])
        assertEquals(HealthPermission.getReadPermission(HeartRateRecord::class), p["heartRate"])
        assertEquals(HealthPermission.getReadPermission(TotalCaloriesBurnedRecord::class), p["totalCalories"])
        assertEquals(HealthPermission.getReadPermission(ActiveCaloriesBurnedRecord::class), p["activeCalories"])
        assertEquals(HealthPermission.getReadPermission(DistanceRecord::class), p["distance"])
        assertEquals(HealthPermission.getReadPermission(SpeedRecord::class), p["speed"])
        assertEquals(HealthPermission.getReadPermission(RestingHeartRateRecord::class), p["restingHeartRate"])
        assertEquals(HealthPermission.PERMISSION_READ_HEALTH_DATA_HISTORY, p["history"])
        assertEquals(8, p.size)
    }

    @Test
    fun sdkConstantsMatchTheClientLibrary() {
        assertEquals(HealthConnectClient.SDK_AVAILABLE, HealthConnectRules.SDK_AVAILABLE)
        assertEquals(HealthConnectClient.SDK_UNAVAILABLE, HealthConnectRules.SDK_UNAVAILABLE)
        assertEquals(HealthConnectClient.SDK_UNAVAILABLE_PROVIDER_UPDATE_REQUIRED, HealthConnectRules.SDK_UNAVAILABLE_PROVIDER_UPDATE_REQUIRED)
        assertEquals("available", HealthConnectRules.sdkStatusName(3))
        assertEquals("update-required", HealthConnectRules.sdkStatusName(2))
        assertEquals("unavailable", HealthConnectRules.sdkStatusName(1))
        assertEquals("unavailable", HealthConnectRules.sdkStatusName(99))
    }

    /** The manifest declares exactly these read permissions, no write and no background permission. */
    @Test
    fun manifestDeclaresOnlyTheReadPermissions() {
        val manifest = listOf("src/main/AndroidManifest.xml", "app/src/main/AndroidManifest.xml")
            .map { File(it) }.first { it.exists() }.readText()
        val declared = Regex("""android:name="(android\.permission\.health\.[A-Z_]+)"""")
            .findAll(manifest).map { it.groupValues[1] }.toSet()
        assertEquals(HealthConnectRules.PERMISSIONS.values.toSet(), declared)
        assertFalse(declared.any { "WRITE" in it || "BACKGROUND" in it || "ROUTE" in it })
        assertTrue("androidx.health.ACTION_SHOW_PERMISSIONS_RATIONALE" in manifest)
        assertTrue("android.intent.action.VIEW_PERMISSION_USAGE" in manifest)
        assertTrue("android.intent.category.HEALTH_PERMISSIONS" in manifest)
        assertTrue("com.google.android.apps.healthdata" in manifest)
    }

    @Test
    fun requestedLeavesHistoryOutWhenUnavailable() {
        val all = HealthConnectRules.requested(true)
        val noHistory = HealthConnectRules.requested(false)
        assertEquals(8, all.size)
        assertEquals(7, noHistory.size)
        assertFalse(HealthPermission.PERMISSION_READ_HEALTH_DATA_HISTORY in noHistory)
    }

    @Test
    fun grantedNamesKeepsKnownPermissionsInOrder() {
        val granted = setOf(
            "android.permission.health.READ_SPEED",
            "android.permission.health.READ_EXERCISE",
            "android.permission.health.READ_STEPS",
        )
        assertEquals(listOf("exercise", "speed"), HealthConnectRules.grantedNames(granted))
        assertEquals(emptyList<String>(), HealthConnectRules.grantedNames(emptySet()))
    }

    @Test
    fun flattenHeartRateClipsSortsAndDropsImplausibleValues() {
        val a = listOf(
            HealthConnectRules.Sample(5_000, 120),
            HealthConnectRules.Sample(1_000, 100),
            HealthConnectRules.Sample(2_000, 20),
            HealthConnectRules.Sample(3_000, 300),
        )
        val b = listOf(
            HealthConnectRules.Sample(500, 90),
            HealthConnectRules.Sample(5_000, 125),
            HealthConnectRules.Sample(9_000, 130),
            HealthConnectRules.Sample(20_000, 140),
        )
        val out = HealthConnectRules.flattenHeartRate(listOf(a, b), 1_000, 10_000)
        assertEquals(
            listOf(
                HealthConnectRules.Sample(1_000, 100),
                HealthConnectRules.Sample(5_000, 125),
                HealthConnectRules.Sample(9_000, 130),
            ),
            out,
        )
    }

    @Test
    fun nearestRestingTakesThePlausibleReadingClosestToTheSession() {
        val day = 24L * 60 * 60 * 1000
        val at = 100 * day
        val readings = listOf(
            HealthConnectRules.Sample(at - 3 * day, 58),
            HealthConnectRules.Sample(at - day / 2, 54),
            HealthConnectRules.Sample(at + day / 4, 200),
            HealthConnectRules.Sample(at + day, 56),
        )
        assertEquals(54L, HealthConnectRules.nearestResting(readings, at))
        // too far: only a reading within the window counts
        assertEquals(null, HealthConnectRules.nearestResting(listOf(HealthConnectRules.Sample(at - 8 * day, 55)), at))
        assertEquals(null, HealthConnectRules.nearestResting(listOf(HealthConnectRules.Sample(at, 24), HealthConnectRules.Sample(at, 121)), at))
        assertEquals(null, HealthConnectRules.nearestResting(emptyList(), at))
    }

    @Test
    fun tokenErrorsAreRecognised() {
        assertTrue(HealthConnectRules.isTokenError(IllegalArgumentException("Invalid changes token")))
        assertTrue(HealthConnectRules.isTokenError(IllegalStateException("Changes token has expired")))
        assertFalse(HealthConnectRules.isTokenError(IllegalStateException("Something else")))
        assertFalse(HealthConnectRules.isTokenError(SecurityException("token")))
    }

    @Test
    fun errorCodes() {
        assertEquals("PERMISSION", HealthConnectRules.errorCode(SecurityException("denied")))
        assertEquals("RATE_LIMITED", HealthConnectRules.errorCode(IllegalStateException("API call quota exceeded")))
        assertEquals("IO", HealthConnectRules.errorCode(java.io.IOException("binder")))
        assertEquals("FAILED", HealthConnectRules.errorCode(IllegalStateException("x")))
    }
}
