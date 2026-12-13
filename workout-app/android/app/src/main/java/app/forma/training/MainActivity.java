package app.forma.training;

import android.os.Bundle;
import com.getcapacitor.BridgeActivity;

public class MainActivity extends BridgeActivity {

    @Override
    public void onCreate(Bundle savedInstanceState) {
        // Local (in-app) plugins must be registered before super.onCreate(), which builds the bridge.
        registerPlugin(RestTimerPlugin.class);
        registerPlugin(BackupFilePlugin.class);
        registerPlugin(WorkoutSessionPlugin.class);
        // Health Connect import, read only (Kotlin, app.forma.training.health; V3-SPEC §7.5).
        registerPlugin(app.forma.training.health.HealthConnectPlugin.class);
        super.onCreate(savedInstanceState);
    }
}
