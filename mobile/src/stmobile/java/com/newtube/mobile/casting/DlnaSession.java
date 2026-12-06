package com.newtube.mobile.casting;

import android.text.TextUtils;

import androidx.annotation.Nullable;

import com.liskovsoft.sharedutils.mylogger.Log;
import com.liskovsoft.sharedutils.okhttp.OkHttpManager;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;

/**
 * UPnP AV control of one DLNA renderer: AVTransport (SetAVTransportURI, Play, Pause, Seek, Stop,
 * GetTransportInfo, GetPositionInfo) and RenderingControl (SetVolume, GetVolume) over SOAP.
 *
 * <p>Every command and the 2 s status poll run on ONE single-thread executor, so SOAP calls never
 * interleave (renderers are famously fragile about that). Listener callbacks arrive on that
 * thread; {@code CastSessionManager} hops to main and re-checks that the session is still current.
 * Player states are reported in Cast v2's vocabulary (PLAYING / BUFFERING / PAUSED / IDLE) so the
 * manager can reuse {@code mapCastV2PlayerState}.</p>
 *
 * <p>A SOAP <i>fault</i> (the renderer answered with an HTTP error) is not the same as the renderer
 * being gone: many receivers fault GetTransportInfo / GetPositionInfo while idle. Only network-level
 * failures count as "unreachable". A control URL that is not a URL at all is reported loudly as
 * unreachable too, instead of killing the worker task silently.</p>
 *
 * <p>Every step is reported through {@link DlnaDebug} (on-screen toasts + dlna-debug.log + /log).</p>
 */
final class DlnaSession {

    interface Listener {
        /** The renderer answered a first request; the session is usable. */
        void onConnected();

        /** Periodic status. Position/duration are ms, or -1 when the renderer does not report them. */
        void onStatus(String playerState, long positionMs, long durationMs);

        void onVolume(int percent);

        /** The renderer rejected the media (SOAP fault) - the session itself is fine. */
        void onLoadFailed(String detail);

        /** The renderer is gone (unreachable or stopped answering). Fired at most once. */
        void onClosed(@Nullable String reason);
    }

    /** The renderer answered, but with an HTTP/UPnP error. It is alive. */
    private static final class SoapFaultException extends IOException {
        SoapFaultException(String message) {
            super(message);
        }
    }

    private static final String TAG = DlnaSession.class.getSimpleName();
    private static final String AV_TRANSPORT = "urn:schemas-upnp-org:service:AVTransport:1";
    private static final String RENDERING_CONTROL = "urn:schemas-upnp-org:service:RenderingControl:1";
    private static final long POLL_INTERVAL_MS = 2_000;
    private static final int MAX_POLL_FAILURES = 3;
    /** Renderers often answer Play with a fault while the new URI is still being accepted. */
    private static final int PLAY_ATTEMPTS = 6;
    private static final long PLAY_RETRY_DELAY_MS = 700;
    /** Some renderers reject SetAVTransportURI sent right on the heels of Stop. */
    private static final long AFTER_STOP_DELAY_MS = 400;

    private final String mAvUrl;
    @Nullable private final String mRcUrl;
    private final Listener mListener;
    private final OkHttpClient mHttp;
    private final ScheduledExecutorService mExec = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "DlnaSession");
        thread.setDaemon(true);
        return thread;
    });

    private volatile boolean mClosed;
    private boolean mClosedReported;
    private int mPollFailures;
    /** Last transport state logged by the poll, so only changes are reported. */
    @Nullable private String mLastLoggedState;
    /** A media URI was accepted before: later loads (seek, quality change) can skip the slow Stop. */
    private boolean mHasLoaded;

    DlnaSession(String avTransportUrl, @Nullable String renderingControlUrl, Listener listener) {
        mAvUrl = avTransportUrl;
        mRcUrl = renderingControlUrl;
        mListener = listener;
        mHttp = OkHttpManager.instance().getClient().newBuilder()
                .connectTimeout(4, TimeUnit.SECONDS)
                .readTimeout(8, TimeUnit.SECONDS)
                .writeTimeout(8, TimeUnit.SECONDS)
                .build();
        DlnaDebug.log("DLNA session created, control URL " + avTransportUrl);
    }

    // ---------------------------------------------------------------------------------
    // Lifecycle
    // ---------------------------------------------------------------------------------

    void start() {
        submit(() -> {
            DlnaDebug.log("DLNA: asking renderer for transport state");
            try {
                String state = transportState();
                DlnaDebug.log("DLNA: renderer answered, state=" + state);
            } catch (SoapFaultException e) {
                // The renderer answered, just not happily (e.g. idle, nothing loaded): it is there.
                DlnaDebug.log("DLNA: renderer fault on first request, continuing: " + e.getMessage());
            } catch (IOException | RuntimeException e) {
                Log.e(TAG, "DLNA renderer unreachable: " + e);
                DlnaDebug.log("DLNA: UNREACHABLE: " + e);
                reportClosed("unreachable");
                return;
            }
            DlnaDebug.log("DLNA: connected, waiting for the app to load the video");
            mListener.onConnected();
            fetchVolume();
            mExec.scheduleWithFixedDelay(this::poll, POLL_INTERVAL_MS, POLL_INTERVAL_MS, TimeUnit.MILLISECONDS);
        });
    }

    /** Stops the TV, then releases the worker. Blocking (bounded by the SOAP timeouts): call off-main. */
    void close() {
        if (mClosed) {
            return;
        }
        mClosed = true;
        DlnaDebug.log("DLNA: session closing");
        mExec.shutdownNow();
        try {
            soapAv("Stop", "");
        } catch (IOException | RuntimeException e) {
            // the TV may already be gone
        }
    }

    // ---------------------------------------------------------------------------------
    // Commands
    // ---------------------------------------------------------------------------------

    /**
     * Set the media, play (retrying while the renderer settles), and seek for a resume. The first load
     * stops the renderer first; after that a new URI is sent straight away (a seek or quality change
     * then costs no Stop and no pause) and only falls back to Stop + retry if the renderer refuses it.
     */
    void load(String url, String mimeType, @Nullable String title, long positionMs) {
        DlnaDebug.log("DLNA: load requested " + mimeType + " @" + positionMs + "ms");
        DlnaDebug.trace("DLNA media url: " + url);
        submit(() -> {
            try {
                String metadata = didl(url, mimeType, title);
                if (!mHasLoaded) {
                    stopBeforeLoad();
                    setUri(url, metadata);
                } else {
                    try {
                        setUri(url, metadata);
                        DlnaDebug.log("DLNA: new URI accepted without a Stop");
                    } catch (SoapFaultException e) {
                        DlnaDebug.log("DLNA: renderer refused a direct URI change (" + e.getMessage()
                                + "), stopping first");
                        stopBeforeLoad();
                        setUri(url, metadata);
                    }
                }
                mHasLoaded = true;
                DlnaDebug.log("DLNA: SetAVTransportURI accepted");
                playWithRetry();
                if (positionMs > 3_000) {
                    seekWhenPlaying(positionMs);
                }
                scheduleStateReport(3);
                scheduleStateReport(8);
            } catch (IOException e) {
                Log.e(TAG, "DLNA load failed: " + e);
                DlnaDebug.log("DLNA: LOAD FAILED: " + e.getMessage());
                if (!mClosed) mListener.onLoadFailed(String.valueOf(e.getMessage()));
            }
        });
    }

    private void stopBeforeLoad() {
        try {
            soapAv("Stop", "");
            DlnaDebug.trace("DLNA: Stop ok");
            pauseFor(AFTER_STOP_DELAY_MS);
        } catch (IOException e) {
            DlnaDebug.trace("DLNA: Stop before load failed (normal when idle): " + e.getMessage());
        }
    }

    private void setUri(String url, String metadata) throws IOException {
        soapAv("SetAVTransportURI", "<CurrentURI>" + esc(url) + "</CurrentURI>"
                + "<CurrentURIMetaData>" + esc(metadata) + "</CurrentURIMetaData>");
    }

    /** Play right after SetAVTransportURI is refused by many renderers until they settle. */
    private void playWithRetry() throws IOException {
        IOException last = null;
        for (int attempt = 1; attempt <= PLAY_ATTEMPTS && !mClosed; attempt++) {
            try {
                soapAv("Play", "<Speed>1</Speed>");
                DlnaDebug.log("DLNA: Play accepted (attempt " + attempt + ")");
                return;
            } catch (IOException e) {
                last = e;
                DlnaDebug.log("DLNA: Play " + attempt + "/" + PLAY_ATTEMPTS + " failed: " + e.getMessage());
                pauseFor(PLAY_RETRY_DELAY_MS);
            }
        }
        throw last != null ? last : new IOException("Play aborted");
    }

    /** A few seconds after Play, report what the renderer says it is doing. */
    private void scheduleStateReport(int afterSeconds) {
        try {
            mExec.schedule(() -> {
                if (mClosed) {
                    return;
                }
                try {
                    String state = transportState();
                    String info = soapAv("GetPositionInfo", "");
                    DlnaDebug.log("DLNA +" + afterSeconds + "s: state=" + state
                            + " pos=" + DialDiscovery.extractTag(info, "RelTime")
                            + " dur=" + DialDiscovery.extractTag(info, "TrackDuration"));
                } catch (IOException e) {
                    DlnaDebug.log("DLNA +" + afterSeconds + "s: status failed: " + e.getMessage());
                }
            }, afterSeconds, TimeUnit.SECONDS);
        } catch (RuntimeException e) {
            // executor already shut down by close()
        }
    }

    private static void pauseFor(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // close() shut the executor down
        }
    }

    void play() {
        command("Play", "<Speed>1</Speed>");
    }

    void pause() {
        command("Pause", "");
    }

    void stop() {
        command("Stop", "");
    }

    void seekTo(long positionMs) {
        command("Seek", "<Unit>REL_TIME</Unit><Target>" + formatTime(positionMs) + "</Target>");
    }

    void setVolume(int percent) {
        if (mRcUrl == null) {
            return;
        }
        int volume = Math.max(0, Math.min(100, percent));
        submit(() -> {
            try {
                soap(mRcUrl, RENDERING_CONTROL, "SetVolume", "<InstanceID>0</InstanceID><Channel>Master</Channel>"
                        + "<DesiredVolume>" + volume + "</DesiredVolume>");
            } catch (IOException e) {
                DlnaDebug.trace("DLNA SetVolume failed: " + e);
            }
        });
    }

    private void command(String action, String args) {
        submit(() -> {
            try {
                soapAv(action, args);
                DlnaDebug.trace("DLNA " + action + " ok");
            } catch (IOException e) {
                DlnaDebug.log("DLNA: " + action + " failed: " + e.getMessage());
            }
        });
    }

    private void submit(Runnable task) {
        if (mClosed) {
            return;
        }
        try {
            mExec.execute(task);
        } catch (RuntimeException e) {
            // executor already shut down by close()
        }
    }

    // ---------------------------------------------------------------------------------
    // Status
    // ---------------------------------------------------------------------------------

    private void poll() {
        if (mClosed) {
            return;
        }
        try {
            String state = transportState();
            String info = soapAv("GetPositionInfo", "");
            mPollFailures = 0;
            if (!state.equals(mLastLoggedState)) {
                mLastLoggedState = state;
                DlnaDebug.log("DLNA: transport state -> " + state);
            }
            mListener.onStatus(playerState(state),
                    parseTime(DialDiscovery.extractTag(info, "RelTime")),
                    parseTime(DialDiscovery.extractTag(info, "TrackDuration")));
        } catch (SoapFaultException e) {
            mPollFailures = 0; // answered with a fault: alive, just no status to report
            DlnaDebug.trace("DLNA poll fault: " + e.getMessage());
        } catch (IOException e) {
            DlnaDebug.trace("DLNA poll failed (" + (mPollFailures + 1) + "/" + MAX_POLL_FAILURES + "): " + e);
            if (++mPollFailures >= MAX_POLL_FAILURES) {
                DlnaDebug.log("DLNA: renderer stopped responding");
                reportClosed("Receiver stopped responding");
            }
        }
    }

    private void fetchVolume() {
        if (mRcUrl == null) {
            return;
        }
        try {
            String xml = soap(mRcUrl, RENDERING_CONTROL, "GetVolume",
                    "<InstanceID>0</InstanceID><Channel>Master</Channel>");
            String value = DialDiscovery.extractTag(xml, "CurrentVolume");
            if (!TextUtils.isEmpty(value)) {
                mListener.onVolume(Integer.parseInt(value.trim()));
            }
        } catch (IOException | NumberFormatException e) {
            // volume is optional
        }
    }

    private String transportState() throws IOException {
        String xml = soapAv("GetTransportInfo", "");
        String state = DialDiscovery.extractTag(xml, "CurrentTransportState");
        return state == null ? "" : state;
    }

    /** A seek sent before the renderer is playing is ignored by most of them: wait for PLAYING. */
    private void seekWhenPlaying(long positionMs) throws IOException {
        for (int attempt = 0; attempt < 14 && !mClosed; attempt++) {
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                return;
            }
            String state;
            try {
                state = transportState();
            } catch (SoapFaultException e) {
                continue; // the renderer is still busy; keep waiting
            }
            if ("PLAYING".equalsIgnoreCase(state)) {
                soapAv("Seek", "<Unit>REL_TIME</Unit><Target>" + formatTime(positionMs) + "</Target>");
                DlnaDebug.log("DLNA: resumed at " + formatTime(positionMs));
                return;
            }
        }
        DlnaDebug.log("DLNA: renderer never reached PLAYING, resume seek skipped");
    }

    private void reportClosed(@Nullable String reason) {
        if (mClosedReported || mClosed) {
            return;
        }
        mClosedReported = true;
        mListener.onClosed(reason);
    }

    /** UPnP TransportState to the Cast v2 player-state words the manager already understands. */
    static String playerState(@Nullable String transportState) {
        if (transportState == null) {
            return "IDLE";
        }
        switch (transportState.toUpperCase(Locale.US)) {
            case "PLAYING":
                return "PLAYING";
            case "TRANSITIONING":
                return "BUFFERING";
            case "PAUSED_PLAYBACK":
            case "PAUSED_RECORDING":
                return "PAUSED";
            default:
                return "IDLE"; // STOPPED, NO_MEDIA_PRESENT, unknown
        }
    }

    // ---------------------------------------------------------------------------------
    // SOAP
    // ---------------------------------------------------------------------------------

    private String soapAv(String action, String args) throws IOException {
        return soap(mAvUrl, AV_TRANSPORT, action, "<InstanceID>0</InstanceID>" + args);
    }

    private String soap(String url, String serviceType, String action, String args) throws IOException {
        String body = "<?xml version=\"1.0\" encoding=\"utf-8\"?>"
                + "<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" "
                + "s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\">"
                + "<s:Body><u:" + action + " xmlns:u=\"" + serviceType + "\">" + args
                + "</u:" + action + "></s:Body></s:Envelope>";
        Request request;
        try {
            request = new Request.Builder().url(url)
                    .header("SOAPACTION", "\"" + serviceType + "#" + action + "\"")
                    .post(RequestBody.create(body.getBytes(StandardCharsets.UTF_8),
                            MediaType.get("text/xml; charset=\"utf-8\"")))
                    .build();
        } catch (IllegalArgumentException e) {
            // OkHttp throws this (not an IOException) for a malformed URL; it must not kill the worker silently.
            throw new IOException("control URL is not a valid URL: " + url);
        }
        try (Response response = mHttp.newCall(request).execute()) {
            String text = response.body() != null ? response.body().string() : "";
            if (!response.isSuccessful()) {
                String code = DialDiscovery.extractTag(text, "errorCode");
                String description = DialDiscovery.extractTag(text, "errorDescription");
                throw new SoapFaultException(action + " HTTP " + response.code()
                        + (code != null ? " UPnP " + code : "")
                        + (description != null ? " " + description : ""));
            }
            return text;
        }
    }

    // ---------------------------------------------------------------------------------
    // Formatting helpers (pure - package-private for JVM tests)
    // ---------------------------------------------------------------------------------

    static String esc(@Nullable String value) {
        if (value == null) {
            return "";
        }
        return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
                .replace("\"", "&quot;").replace("'", "&apos;");
    }

    static String didl(String url, String mimeType, @Nullable String title) {
        return "<DIDL-Lite xmlns=\"urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/\" "
                + "xmlns:dc=\"http://purl.org/dc/elements/1.1/\" "
                + "xmlns:upnp=\"urn:schemas-upnp-org:metadata-1-0/upnp/\">"
                + "<item id=\"0\" parentID=\"-1\" restricted=\"1\">"
                + "<dc:title>" + esc(TextUtils.isEmpty(title) ? "MeeTube" : title) + "</dc:title>"
                + "<upnp:class>object.item.videoItem</upnp:class>"
                + "<res protocolInfo=\"http-get:*:" + mimeType
                + ":DLNA.ORG_OP=01;DLNA.ORG_CI=0;DLNA.ORG_FLAGS=01700000000000000000000000000000\">"
                + esc(url) + "</res></item></DIDL-Lite>";
    }

    /** {@code H:MM:SS} for the Seek target. */
    static String formatTime(long ms) {
        long totalSeconds = Math.max(ms, 0) / 1000;
        return String.format(Locale.US, "%d:%02d:%02d", totalSeconds / 3600, totalSeconds / 60 % 60, totalSeconds % 60);
    }

    /** {@code H:MM:SS[.fff]} to ms; -1 for missing, NOT_IMPLEMENTED or malformed. */
    static long parseTime(@Nullable String value) {
        if (TextUtils.isEmpty(value)) {
            return -1;
        }
        try {
            String[] parts = value.trim().split(":");
            if (parts.length != 3) {
                return -1;
            }
            double seconds = Double.parseDouble(parts[2]);
            return (Long.parseLong(parts[0]) * 3600L + Long.parseLong(parts[1]) * 60L) * 1000L
                    + Math.round(seconds * 1000);
        } catch (NumberFormatException e) {
            return -1;
        }
    }
}
