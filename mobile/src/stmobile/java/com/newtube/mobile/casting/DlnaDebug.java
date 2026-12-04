package com.newtube.mobile.casting;

import android.annotation.SuppressLint;
import android.app.Application;
import android.content.Context;
import android.os.Handler;
import android.os.Looper;
import android.widget.Toast;

import androidx.annotation.Nullable;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.ArrayDeque;
import java.util.Date;
import java.util.Deque;
import java.util.Locale;

/**
 * Debug trail for the DLNA cast route. Every {@link #log} shows the last few lines as an on-screen
 * toast (so a screen recording captures them) and appends to
 * {@code Android/data/<app id>/files/dlna-debug.log} on shared storage; {@link #trace} only goes to
 * the file and logcat. Both also land in an in-memory ring buffer ({@link #dump}) that the relay
 * serves as a web page: open the relay's address in any browser (path /log) to read the whole trail.
 * Needs no Context plumbing: it reaches the Application reflectively.
 */
final class DlnaDebug {
    private static final String TAG = "DlnaDebug";
    private static final int SHOWN_LINES = 3;
    private static final int MAX_BUFFERED_LINES = 400;
    private static final long MAX_FILE_BYTES = 256 * 1024;

    private static final Handler MAIN = new Handler(Looper.getMainLooper());
    private static final Deque<String> RECENT = new ArrayDeque<>();
    private static final Deque<String> HISTORY = new ArrayDeque<>();
    private static final SimpleDateFormat TIME = new SimpleDateFormat("HH:mm:ss.SSS", Locale.US);
    @Nullable private static Toast sToast;
    @Nullable private static File sFile;
    private static boolean sFileResolved;

    private DlnaDebug() {
    }

    /** On-screen toast + file + logcat + history. */
    static void log(String message) {
        write(message, true);
    }

    /** File + logcat + history only (chatty details). */
    static void trace(String message) {
        write(message, false);
    }

    /** The recent trail, oldest first, one line each with a time stamp. */
    static String dump() {
        StringBuilder text = new StringBuilder();
        synchronized (HISTORY) {
            for (String line : HISTORY) {
                text.append(line).append('\n');
            }
        }
        return text.length() == 0 ? "(nothing logged yet)\n" : text.toString();
    }

    private static void write(String message, boolean toast) {
        android.util.Log.d(TAG, message);
        String line;
        synchronized (TIME) {
            line = TIME.format(new Date()) + "  " + message;
        }
        synchronized (HISTORY) {
            HISTORY.addLast(line);
            while (HISTORY.size() > MAX_BUFFERED_LINES) {
                HISTORY.removeFirst();
            }
        }
        appendToFile(line);
        if (!toast) {
            return;
        }
        synchronized (RECENT) {
            RECENT.addLast(message);
            while (RECENT.size() > SHOWN_LINES) {
                RECENT.removeFirst();
            }
        }
        MAIN.post(DlnaDebug::showToast);
    }

    private static void showToast() {
        Context context = context();
        if (context == null) {
            return;
        }
        StringBuilder text = new StringBuilder();
        synchronized (RECENT) {
            for (String line : RECENT) {
                if (text.length() > 0) {
                    text.append('\n');
                }
                text.append(line);
            }
        }
        try {
            if (sToast != null) {
                sToast.cancel();
            }
            sToast = Toast.makeText(context, text.toString(), Toast.LENGTH_LONG);
            sToast.show();
        } catch (RuntimeException e) {
            android.util.Log.e(TAG, "toast failed: " + e);
        }
    }

    private static synchronized void appendToFile(String line) {
        File file = resolveFile();
        if (file == null) {
            return;
        }
        try {
            if (file.length() > MAX_FILE_BYTES) {
                file.delete();
            }
            try (FileWriter writer = new FileWriter(file, true)) {
                writer.write(line + "\n");
            }
        } catch (IOException e) {
            android.util.Log.e(TAG, "log file write failed: " + e);
        }
    }

    @Nullable
    private static File resolveFile() {
        if (!sFileResolved) {
            sFileResolved = true;
            Context context = context();
            File dir = context != null ? context.getExternalFilesDir(null) : null;
            if (dir != null) {
                sFile = new File(dir, "dlna-debug.log");
            }
        }
        return sFile;
    }

    @Nullable
    @SuppressLint("PrivateApi")
    private static Context context() {
        try {
            Application app = (Application) Class.forName("android.app.ActivityThread")
                    .getMethod("currentApplication").invoke(null);
            return app;
        } catch (Exception e) {
            return null;
        }
    }
}
