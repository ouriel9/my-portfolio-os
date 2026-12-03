package app.forma.training;

import android.app.Activity;
import android.content.ActivityNotFoundException;
import android.content.Intent;
import android.database.Cursor;
import android.net.Uri;
import android.provider.DocumentsContract;
import android.provider.OpenableColumns;
import androidx.activity.result.ActivityResult;
import androidx.annotation.Nullable;
import com.getcapacitor.JSObject;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.ActivityCallback;
import com.getcapacitor.annotation.CapacitorPlugin;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Saves an export (JSON backup, CSV of sets) where the user chooses, through the system
 * "save as" screen (Storage Access Framework, ACTION_CREATE_DOCUMENT). Android WebView drops
 * {@code <a download>} clicks (no DownloadListener), so the web save path writes nothing here.
 * Registered in MainActivity; JS: registerPlugin('BackupFile') (src/native/backupFile.ts).
 *
 * <p>save({ fileName, mimeType, text }) resolves { saved: true, name } once the text is written
 * (UTF-8), { saved: false } when the user backs out, and rejects when the file can't be written.
 */
@CapacitorPlugin(name = "BackupFile")
public class BackupFilePlugin extends Plugin {

    @PluginMethod
    public void save(PluginCall call) {
        String fileName = call.getString("fileName");
        String text = call.getString("text");
        if (fileName == null || fileName.isEmpty() || text == null) {
            call.reject("fileName and text are required", "INVALID_ARGUMENT");
            return;
        }
        String mimeType = call.getString("mimeType");
        if (mimeType == null || mimeType.isEmpty()) mimeType = "application/octet-stream";

        Intent intent = new Intent(Intent.ACTION_CREATE_DOCUMENT);
        intent.addCategory(Intent.CATEGORY_OPENABLE);
        intent.setType(mimeType);
        intent.putExtra(Intent.EXTRA_TITLE, fileName);
        try {
            // The call (and its text) is kept by the bridge until onSaveResult.
            startActivityForResult(call, intent, "onSaveResult");
        } catch (ActivityNotFoundException e) {
            call.reject("No app can save files on this device", "UNAVAILABLE", e);
        }
    }

    @ActivityCallback
    private void onSaveResult(PluginCall call, ActivityResult result) {
        // Null when the activity was recreated while the save screen was open: nothing to answer.
        if (call == null) return;
        Intent data = result.getData();
        final Uri uri = data != null ? data.getData() : null;
        if (result.getResultCode() != Activity.RESULT_OK || uri == null) {
            JSObject r = new JSObject();
            r.put("saved", false);
            call.resolve(r);
            return;
        }
        final String text = call.getString("text", "");
        // Off the main thread: a backup can be a few MB, and the provider may be remote (Drive).
        getBridge().execute(() -> write(call, uri, text));
    }

    private void write(PluginCall call, Uri uri, String text) {
        try (OutputStream out = getContext().getContentResolver().openOutputStream(uri)) {
            if (out == null) throw new IOException("No output stream for " + uri);
            out.write(text.getBytes(StandardCharsets.UTF_8));
            out.flush();
        } catch (IOException | RuntimeException e) {
            // RuntimeException: SecurityException / IllegalArgumentException from the provider.
            // Don't leave an empty or half-written file that looks like a backup.
            try {
                DocumentsContract.deleteDocument(getContext().getContentResolver(), uri);
            } catch (Exception ignored) {
                // Best effort.
            }
            call.reject("The file could not be written", "WRITE_FAILED", e);
            return;
        }
        JSObject r = new JSObject();
        r.put("saved", true);
        String name = displayName(uri);
        if (name != null) r.put("name", name);
        call.resolve(r);
    }

    /** The name the provider stored the document under (the user may have renamed it). */
    @Nullable
    private String displayName(Uri uri) {
        try (Cursor c = getContext().getContentResolver().query(uri, new String[] { OpenableColumns.DISPLAY_NAME }, null, null, null)) {
            if (c != null && c.moveToFirst()) {
                int i = c.getColumnIndex(OpenableColumns.DISPLAY_NAME);
                if (i >= 0 && !c.isNull(i)) return c.getString(i);
            }
        } catch (Exception e) {
            // Optional detail: the file is written either way.
        }
        return null;
    }
}
