package app.forma.training.health

import android.content.Intent
import android.net.Uri
import android.os.Bundle
import android.widget.Button
import androidx.activity.enableEdgeToEdge
import androidx.appcompat.app.AppCompatActivity
import androidx.core.view.ViewCompat
import androidx.core.view.WindowInsetsCompat
import androidx.health.connect.client.HealthConnectClient
import app.forma.training.R

/**
 * The privacy screen Health Connect requires (V3-SPEC §7.5, §10.2 row 23): what Spotter reads, why,
 * that it writes nothing and nothing leaves the phone, and how to revoke access. Health Connect opens
 * it from its permission screen (ACTION_SHOW_PERMISSIONS_RATIONALE); on Android 14+ the system opens it
 * through the ViewPermissionUsageActivity alias (AndroidManifest.xml). Static text only: it reads no
 * data and needs no permission.
 */
class HealthPermissionsRationaleActivity : AppCompatActivity() {

    override fun onCreate(savedInstanceState: Bundle?) {
        // Transparent system bars with icons that follow the light / dark theme. Without it, Android
        // 15+ (edge to edge for targetSdk 35+) keeps light status bar icons on the light background,
        // where the clock and battery disappear.
        enableEdgeToEdge()
        super.onCreate(savedInstanceState)
        setContentView(R.layout.hc_rationale)

        // Keep the text and buttons clear of the system bars.
        val root = findViewById<android.view.View>(R.id.hc_rationale_root)
        ViewCompat.setOnApplyWindowInsetsListener(root) { v, insets ->
            val bars = insets.getInsets(WindowInsetsCompat.Type.systemBars() or WindowInsetsCompat.Type.displayCutout())
            v.setPadding(bars.left, bars.top, bars.right, bars.bottom)
            WindowInsetsCompat.CONSUMED
        }

        findViewById<Button>(R.id.hc_rationale_settings).setOnClickListener { openSettings() }
        findViewById<Button>(R.id.hc_rationale_close).setOnClickListener { finish() }
    }

    private fun openSettings() {
        val intents = listOf(
            Intent(HealthConnectClient.ACTION_HEALTH_CONNECT_SETTINGS),
            Intent(Intent.ACTION_VIEW, Uri.parse("market://details?id=${HealthConnectRules.PROVIDER_PACKAGE}")),
        )
        for (intent in intents) {
            try {
                startActivity(intent)
                return
            } catch (e: Exception) {
                // Try the next one.
            }
        }
    }
}
