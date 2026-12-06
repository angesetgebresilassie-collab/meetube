package com.newtube.mobile.casting;

import android.content.Context;
import android.content.Intent;
import android.os.Handler;
import android.os.Looper;
import android.os.SystemClock;
import android.text.TextUtils;

import androidx.annotation.Nullable;
import androidx.core.content.ContextCompat;

import com.liskovsoft.mediaserviceinterfaces.CastSenderService;
import com.liskovsoft.mediaserviceinterfaces.RemoteControlService;
import com.liskovsoft.mediaserviceinterfaces.data.CastEvent;
import com.liskovsoft.mediaserviceinterfaces.data.MediaFormat;
import com.liskovsoft.mediaserviceinterfaces.data.MediaItemFormatInfo;
import com.liskovsoft.sharedutils.helpers.MessageHelpers;
import com.liskovsoft.sharedutils.mylogger.Log;
import com.liskovsoft.sharedutils.rx.RxHelper;
import com.liskovsoft.smartyoutubetv2.tv.R;
import com.liskovsoft.youtubeapi.service.YouTubeServiceManager;
import com.newtube.mobile.casting.castv2.CastV2Session;
import com.newtube.mobile.casting.castv2.MdxScreenIdReader;
import com.newtube.mobile.casting.proxy.CastProxyServer;
import com.newtube.mobile.casting.proxy.MpdRewriter;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Locale;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import io.reactivex.rxjava3.android.schedulers.AndroidSchedulers;
import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.schedulers.Schedulers;

/**
 * App-side owner of the one active cast session (CASTING.md "Shared architecture").
 *
 * <p>Public API + {@link Listener} contract are route-agnostic: the player overlay and
 * {@link CastSessionService} talk only to this class. Internally a session is exactly one
 * {@link Connection} - {@link LoungeConnection} (Route B: Lounge sender in the MediaServiceCore
 * fork), {@link CastV2Connection} (Route A: Cast v2 Default Media Receiver fed by the on-phone
 * {@link CastProxyServer}) or {@link DlnaConnection} (Route C: a DLNA / UPnP renderer fed one stream
 * by the on-phone {@link DlnaMediaServer}: a muxed MP4 when YouTube offers one, otherwise the
 * separate H.264 + AAC tracks remuxed into an MPEG transport stream by {@link DlnaTsMuxer}). The
 * manager tracks shared session
 * state (target, videoId, position/duration/play-state), fans it out to {@link Listener}s on the
 * main thread and routes transport commands to the connection. It also starts/stops
 * {@link CastSessionService}, the foreground service that keeps the session alive (wifi lock +
 * notification) while the app is backgrounded.</p>
 *
 * <p><b>One-session invariant + dead-connection guarding</b> (the CLAUDE.md eviction-timeline
 * rule): {@code connect()} tears the previous session down IMMEDIATELY (the async
 * {@code disconnect()} would race the new session), and {@link #endSession} nulls
 * {@link #mConnection} BEFORE destroying it, so every connection callback - all of which hop to
 * the main thread first - re-checks {@link #isCurrent} and becomes a no-op once its session is
 * dead. The Lounge path additionally relies on Rx disposal (disposing the connect stream stops
 * its callbacks at the source).</p>
 *
 * <p>The Lounge sender implementation lives in the MediaServiceCore fork and may not have landed
 * yet: {@code getCastSenderService()} defaults to null. Lounge paths null-check it and degrade
 * gracefully ({@link #isSenderAvailable()} gates the UI affordances); Routes A and C never need it.</p>
 *
 * <p>The DLNA route reports its route choice, session end reasons and the whole load pipeline
 * (stream formats offered, the one picked, every failure) through {@link DlnaDebug}.</p>
 *
 * <p>DLNA quality and seeking: the quality ceiling set through {@link #setDirectQualityHeight} (the same
 * call the Direct-cast picker makes) re-picks the video track and restarts the stream where the TV
 * is; {@link #getCastQualityHeights} lists what the video offers. A seek on an MP4 is a UPnP Seek; on
 * the MPEG-TS remux (which the TV cannot seek) it is a new stream started at the wanted position.</p>
 */
public class CastSessionManager {

    public interface Listener {
        /** A session was established (main thread). */
        void onCastSessionStarted(CastTarget target);

        /** Playback state on the TV changed (main thread). Values are normalized to ms. */
        void onCastSessionState(@Nullable String videoId, long positionMs, long durationMs, boolean playing);

        /** The session ended - user disconnect, TV-side stop or error (main thread). */
        void onCastSessionEnded(@Nullable String reason);

        /**
         * The manager entered/left the "connecting" window (main thread): a session is being
         * established (or an auto-fallback is resolving) but isn't usable yet. UI hint only -
         * the browse/player cast icons show a spinner. Fired on CHANGE, deduped. Default no-op
         * keeps existing listeners source-compatible.
         */
        default void onCastConnectingChanged(boolean connecting) {
        }
    }

    /**
     * One route's session implementation. Lifecycle: {@code start()} once; then either the user's
     * {@code disconnect()} (route-specific semantics, must end in {@link #endSession}) or the
     * manager's {@link #endSession} calling {@code destroy()} (immediate, no remote stop, never
     * calls back into the manager). Transport commands are only routed while {@link #mConnected}.
     */
    interface Connection {
        void start();

        void disconnect();

        void destroy();

        void loadVideo(String videoId, long positionMs);

        void play();

        void pause();

        void seekTo(long positionMs);

        void stopVideo();

        /** Absolute receiver volume, already clamped to 0-100 by the manager. */
        void setVolume(int volumePercent);
    }

    private static final String TAG = CastSessionManager.class.getSimpleName();

    @SuppressWarnings("StaticFieldLeak") // holds the application context only
    private static CastSessionManager sInstance;

    private final Context mContext;
    private final Handler mMainHandler = new Handler(Looper.getMainLooper());
    private final List<Listener> mListeners = new CopyOnWriteArrayList<>();

    @Nullable
    private Connection mConnection;
    @Nullable
    private CastTarget mTarget;
    private boolean mConnected;
    @Nullable
    private String mVideoId;
    private long mPositionMs = -1;
    private long mDurationMs = -1;
    private int mState = RemoteControlService.STATE_IDLE;
    /** elapsedRealtime of the last position-bearing event, for playing-state interpolation. */
    private long mPositionTimestamp;
    /**
     * TV volume as a 0-100 percentage; -1 until either route reports it (Lounge
     * TYPE_VOLUME_CHANGE / Cast v2 RECEIVER_STATUS) or a local set establishes a baseline.
     */
    private int mVolumePercent = -1;

    CastSessionManager(Context context) {
        mContext = context.getApplicationContext();
    }

    public static synchronized CastSessionManager instance(Context context) {
        if (sInstance == null) {
            sInstance = new CastSessionManager(context);
        }
        return sInstance;
    }

    // ---------------------------------------------------------------------------------
    // Sender availability (Lounge routes only - Route A is self-contained)
    // ---------------------------------------------------------------------------------

    /** The Lounge sender (MediaServiceCore fork). Null until the submodule implementation lands. */
    @Nullable
    public CastSenderService getSender() {
        CastSenderService sender = YouTubeServiceManager.instance().getCastSenderService();
        if (sender == null) {
            Log.d(TAG, "CastSenderService not available yet (submodule implementation pending)");
        }
        return sender;
    }

    public boolean isSenderAvailable() {
        return YouTubeServiceManager.instance().getCastSenderService() != null;
    }

    // ---------------------------------------------------------------------------------
    // Session lifecycle
    // ---------------------------------------------------------------------------------

    /**
     * Explicit receiver choice. Resolve/launch it if necessary, without switching to other apps.
     *
     * @return false when no usable route or sender is available
     */
    public boolean connect(CastTarget target) {
        return target != null && startRoutePlan(Collections.singletonList(target));
    }

    /** Direct cast and DLNA need no Lounge sender: the phone drives the receiver itself. */
    private static boolean isSelfContained(CastTarget target) {
        return target.getRoute() == CastTarget.Route.CAST_V2 || target.getRoute() == CastTarget.Route.DLNA;
    }

    private boolean connectResolved(CastTarget target, CastRoutePlan plan) {
        // Tear down the old route with fallback disabled, then install the remaining route plan.
        mFallbackArmed = false;
        mFallbackSessionEnabled = false;
        mFallbackToken = null;
        mRoutePlan = null;
        if (target == null || !target.isConnectable()) {
            notifyConnectingState(); // the token clear above may have ended a pending fallback
            return false;
        }
        if (!isSelfContained(target) && getSender() == null) {
            notifyConnectingState();
            return false;
        }

        teardown(); // one session at a time (immediate - the async disconnect() would race the new session)

        mTarget = target;
        resetPlaybackState();
        mRoutePlan = plan;
        mFallbackArmed = plan.hasNext();
        mFallbackSessionEnabled = plan.hasNext();
        mConnection = createConnection(target);
        mConnection.start();
        notifyConnectingState(); // spinner on: session in flight
        return true;
    }

    Connection createConnection(CastTarget target) {
        if (target.getRoute() == CastTarget.Route.CAST_V2) {
            return new CastV2Connection(target);
        }
        if (target.getRoute() == CastTarget.Route.DLNA) {
            return new DlnaConnection(target);
        }
        return new LoungeConnection(target);
    }

    /**
     * Build the ad-free-first route plan for a receiver and its paired apps. The picker normally
     * supplies its complete discovery group through the list overload.
     */
    public boolean connectWithFallback(CastTarget target) {
        if (target == null) return false;
        CastDeviceRegistry devices = new CastDeviceRegistry();
        devices.add(target);
        for (CastTarget saved : CastPrefs.getPairedTargets(mContext)) devices.add(saved);
        return connectWithFallback(devices.deviceFor(target).routes());
    }

    public boolean connectWithFallback(List<CastTarget> routes) {
        return startRoutePlan(routes);
    }

    private boolean startRoutePlan(List<CastTarget> routes) {
        List<CastTarget> usable = new ArrayList<>();
        for (CastTarget route : routes) {
            if (isSelfContained(route) || isSenderAvailable()) usable.add(route);
        }
        StringBuilder order = new StringBuilder();
        for (CastTarget route : usable) {
            if (order.length() > 0) order.append(" > ");
            order.append(route.getRoute());
        }
        DlnaDebug.log("Cast route plan: " + (usable.isEmpty() ? "NONE usable" : order));
        if (usable.isEmpty()) return false;
        cancelRouteResolution();
        return startNextRoute(new CastRoutePlan(usable), null);
    }

    /**
     * User-initiated disconnect (overlay button / notification action). Route-specific:
     * <ul>
     *   <li>Lounge stops playback on the TV FIRST, then tears down - the phone resumes local
     *       playback on session end, so without the remote stop both screens play at once.</li>
     *   <li>Cast v2 just closes the session ({@link CastV2Session#close()} sends the receiver
     *       STOP, so the TV app closes - double playback is impossible by construction) and stops
     *       the proxy. No stop-then-wait dance; it stays snappy.</li>
     *   <li>DLNA is the same: {@code DlnaSession.close()} sends AVTransport Stop, then the relay stops.</li>
     * </ul>
     */
    public void disconnect() {
        // Explicit user disconnect also cancels any armed/pending auto-fallback.
        mFallbackArmed = false;
        mFallbackSessionEnabled = false;
        mFallbackToken = null;
        mRoutePlan = null;
        cancelRouteResolution();
        Connection connection = mConnection;
        if (connection == null) {
            teardown();
            notifyConnectingState();
            return;
        }
        connection.disconnect();
    }

    /** Immediate session teardown - no remote stop. Also called defensively before a new connect. */
    private void teardown() {
        if (mConnection != null || mConnected || mTarget != null) {
            endSession(null);
        }
    }

    /**
     * The one place a session dies. Order matters for the dead-callback guard: {@link #mConnection}
     * is nulled BEFORE {@code destroy()}, so any callback the dying connection still emits fails
     * its {@link #isCurrent} check instead of touching the (possibly brand-new) session state.
     */
    private void endSession(@Nullable String reason) {
        CastRoutePlan plan = mRoutePlan;
        boolean fallback = mFallbackArmed && reason != null && plan != null && plan.hasNext();
        CastTarget ended = mTarget;
        if (ended != null && ended.getRoute() == CastTarget.Route.DLNA) {
            DlnaDebug.log("DLNA session ended, reason=" + reason
                    + (fallback ? " (falling back to the next route)" : ""));
        }
        mRoutePlan = null;
        mFallbackArmed = false; // the next route installs its own remaining fallback plan
        mFallbackSessionEnabled = false;
        boolean wasActive = mConnection != null || mConnected || mTarget != null;
        Connection connection = mConnection;
        mConnection = null;
        if (connection != null) {
            connection.destroy();
        }
        mConnected = false;
        mTarget = null;
        CastSessionService.stop(mContext);
        if (wasActive) {
            for (Listener listener : mListeners) {
                listener.onCastSessionEnded(reason);
            }
        }
        resetPlaybackState();
        if (fallback) {
            // After the ended/reset fanout, so the fallback's connect() starts from clean state.
            startNextRoute(plan, reason);
        }
        // Once the fallback decision ran: a started fallback keeps the spinner up (new session
        // or pending mdx read), a plain end turns it off.
        notifyConnectingState();
    }

    /** Dead-session guard: callbacks from a torn-down connection must never touch manager state. */
    private boolean isCurrent(Connection connection) {
        return mConnection == connection;
    }

    private void resetPlaybackState() {
        mConnected = false;
        mVideoId = null;
        mPositionMs = -1;
        mDurationMs = -1;
        mState = RemoteControlService.STATE_IDLE;
        mPositionTimestamp = 0;
        mVolumePercent = -1;
    }

    private void notifyState() {
        for (Listener listener : mListeners) {
            listener.onCastSessionState(mVideoId, getPositionMs(), mDurationMs, isPlayingOnTv());
        }
    }

    /** Shared TYPE_CONNECTED flow: mark connected, start the FGS, tell the UI (main thread). */
    private void handleConnected() {
        mConnected = true;
        notifyConnectingState(); // spinner off before the started fanout repaints the icons
        CastSessionService.start(mContext);
        CastTarget target = mTarget;
        for (Listener listener : mListeners) {
            listener.onCastSessionStarted(target);
        }
    }

    // ---------------------------------------------------------------------------------
    // State accessors
    // ---------------------------------------------------------------------------------

    public boolean isConnected() {
        return mConnected;
    }

    /**
     * A connect attempt is in flight but not usable yet: session starting (picker tap ->
     * onConnected takes the DMR ~4s, a Lounge bind ~1-2s) or an auto-fallback resolving its
     * screenId over the mdx shim (up to 15s). Drives the cast-icon spinner.
     */
    public boolean isConnecting() {
        return (mConnection != null && !mConnected) || mFallbackToken != null;
    }

    /** Last value handed to {@link Listener#onCastConnectingChanged} (dedupe on change). */
    private boolean mNotifiedConnecting;

    /** Recompute + fan out the connecting hint; call after every state transition. */
    private void notifyConnectingState() {
        boolean connecting = isConnecting();
        if (connecting == mNotifiedConnecting) {
            return;
        }
        mNotifiedConnecting = connecting;
        for (Listener listener : mListeners) {
            listener.onCastConnectingChanged(connecting);
        }
    }

    @Nullable
    public CastTarget getTarget() {
        return mTarget;
    }

    @Nullable
    public String getVideoId() {
        return mVideoId;
    }

    /** Last reported TV position, interpolated forward while the TV reports "playing". */
    public long getPositionMs() {
        if (mPositionMs < 0) {
            return -1;
        }
        long position = mPositionMs;
        if (mState == RemoteControlService.STATE_PLAYING && mPositionTimestamp > 0) {
            position += SystemClock.elapsedRealtime() - mPositionTimestamp;
        }
        return mDurationMs > 0 ? Math.min(position, mDurationMs) : position;
    }

    public long getDurationMs() {
        return mDurationMs;
    }

    public boolean isPlayingOnTv() {
        return mState == RemoteControlService.STATE_PLAYING;
    }

    /**
     * True when the phone itself feeds the receiver (Cast v2 Default Media Receiver through the
     * local proxy, or a DLNA renderer through the local relay): the routes that have a phone-side
     * quality ceiling ({@link #getDirectQualityHeight} / {@link #setDirectQualityHeight}).
     */
    public boolean isDirectRoute() {
        return mTarget != null && (mTarget.getRoute() == CastTarget.Route.CAST_V2
                || mTarget.getRoute() == CastTarget.Route.DLNA);
    }

    /** True when the session is a DLNA / UPnP renderer fed by the on-phone relay. */
    public boolean isDlnaRoute() {
        return mTarget != null && mTarget.getRoute() == CastTarget.Route.DLNA;
    }

    /** Selected Direct-cast / DLNA quality ceiling; {@code 0} means Auto (1080p Direct, 720p DLNA). */
    public int getDirectQualityHeight() {
        Connection connection = mConnection;
        if (connection instanceof CastV2Connection) {
            return ((CastV2Connection) connection).getVideoHeightCap();
        }
        if (connection instanceof DlnaConnection) {
            return ((DlnaConnection) connection).getHeightCap();
        }
        return 0;
    }

    /**
     * Resolutions (px tall, tallest first) the current DLNA video can be cast at, from the answer
     * YouTube gave for it. Empty when this is not a DLNA session or nothing is loaded yet.
     */
    public List<Integer> getCastQualityHeights() {
        Connection connection = mConnection;
        return connection instanceof DlnaConnection
                ? ((DlnaConnection) connection).getAvailableHeights() : Collections.<Integer>emptyList();
    }

    /** Height of the video the TV is playing on DLNA (what Auto resolved to), or 0 when unknown. */
    public int getCastPlayingHeight() {
        Connection connection = mConnection;
        return connection instanceof DlnaConnection ? ((DlnaConnection) connection).getPlayingHeight() : 0;
    }

    // ---------------------------------------------------------------------------------
    // Transport commands (valid only while connected; optimistic local state, real work async)
    // ---------------------------------------------------------------------------------

    public void loadVideo(String videoId, long positionMs) {
        if (TextUtils.isEmpty(videoId)) {
            return;
        }
        Connection connection = mConnection;
        if (connection == null || !mConnected) {
            return;
        }
        // Optimistic: remember what the TV is (about to be) playing so a locally initiated load
        // isn't re-routed again when setVideo() sees it (MobilePlaybackActivity hook).
        mVideoId = videoId;
        mPositionMs = Math.max(positionMs, 0);
        mPositionTimestamp = SystemClock.elapsedRealtime();
        connection.loadVideo(videoId, positionMs);
    }

    public void play() {
        Connection connection = mConnection;
        if (connection != null && mConnected) {
            mState = RemoteControlService.STATE_PLAYING;
            connection.play();
            notifyState();
        }
    }

    public void pause() {
        Connection connection = mConnection;
        if (connection != null && mConnected) {
            // Fold the interpolated head start into the stored position before freezing it.
            mPositionMs = getPositionMs();
            mPositionTimestamp = SystemClock.elapsedRealtime();
            mState = RemoteControlService.STATE_PAUSED;
            connection.pause();
            notifyState();
        }
    }

    public void seekTo(long positionMs) {
        Connection connection = mConnection;
        if (connection != null && mConnected) {
            mPositionMs = Math.max(positionMs, 0);
            mPositionTimestamp = SystemClock.elapsedRealtime();
            connection.seekTo(positionMs);
            notifyState();
        }
    }

    public void stopVideo() {
        Connection connection = mConnection;
        if (connection != null && mConnected) {
            connection.stopVideo();
        }
    }

    /**
     * Change the phone-fed quality ceiling without reconnecting, then resume at the TV's current
     * position. {@code 0} restores Auto.
     *
     * <p>Direct cast: the proxy rebuilds its DASH manifest with only compatible rungs at or below
     * the requested height (Auto = up to 1080p). DLNA: the video track is re-picked at or below
     * the height (the closest one when the video has no exact match; Auto = 720p, what a satellite
     * receiver decodes comfortably) and the stream restarts from the current position.</p>
     */
    public boolean setDirectQualityHeight(int height) {
        Connection connection = mConnection;
        if (!mConnected || TextUtils.isEmpty(mVideoId)) {
            return false;
        }
        if (connection instanceof CastV2Connection) {
            ((CastV2Connection) connection).setVideoHeightCap(height);
            connection.loadVideo(mVideoId, Math.max(getPositionMs(), 0));
            return true;
        }
        if (connection instanceof DlnaConnection) {
            DlnaConnection dlna = (DlnaConnection) connection;
            dlna.setHeightCap(height);
            dlna.reloadForQuality(Math.max(getPositionMs(), 0));
            return true;
        }
        return false;
    }

    /** Select/disable receiver-side captions on a YouTube or SmartTube Lounge session. */
    public boolean setReceiverSubtitle(@Nullable String vssId, @Nullable String languageCode) {
        Connection connection = mConnection;
        if (!(connection instanceof LoungeConnection) || !mConnected || TextUtils.isEmpty(mVideoId)) {
            return false;
        }
        ((LoungeConnection) connection).setSubtitle(mVideoId, vssId, languageCode);
        return true;
    }

    /**
     * Leave Direct cast for TV-app controls, preferring a paired SmartTube receiver.
     */
    public boolean switchDirectSessionToTvApp() {
        CastTarget target = mTarget;
        if (!mConnected || target == null || target.getRoute() != CastTarget.Route.CAST_V2
                || !isSenderAvailable() || TextUtils.isEmpty(target.getCastHost())) {
            return false;
        }
        CastDeviceRegistry devices = new CastDeviceRegistry();
        devices.add(target);
        for (CastTarget saved : CastPrefs.getPairedTargets(mContext)) devices.add(saved);
        List<CastTarget> apps = devices.deviceFor(target).routes();
        apps.removeIf(route -> route.getRoute() == CastTarget.Route.CAST_V2);
        return connectWithFallback(apps);
    }

    // ---------------------------------------------------------------------------------
    // TV volume (hardware volume keys route here while a session is connected)
    // ---------------------------------------------------------------------------------

    /** Baseline when a volume key arrives before any route reported the TV's real volume. */
    static final int VOLUME_BASELINE_PERCENT = 50;
    /** Per-volume-key-press step. */
    public static final int VOLUME_STEP_PERCENT = 5;

    /** Last known TV volume, 0-100; -1 while unknown (no volume event / local set yet). */
    public int getVolumePercent() {
        return mVolumePercent;
    }

    /** Set absolute TV volume (clamped to 0-100). Tracked optimistically like the transport state. */
    public void setVolumePercent(int volumePercent) {
        Connection connection = mConnection;
        if (connection == null || !mConnected) {
            return;
        }
        // Optimistic local tracking (mirrors play/pause/seek): both routes echo the real value
        // back asynchronously (Lounge TYPE_VOLUME_CHANGE / Cast v2 RECEIVER_STATUS) and correct us.
        mVolumePercent = clampVolumePercent(volumePercent);
        connection.setVolume(mVolumePercent);
    }

    /**
     * Relative TV volume change (volume keys: +/-{@link #VOLUME_STEP_PERCENT}).
     *
     * <p>Known limitation: both routes take ABSOLUTE volume on the wire, so when no volume event
     * has arrived yet the first press jumps to {@link #VOLUME_BASELINE_PERCENT} +/- delta rather
     * than nudging the TV's actual level. The very next status/volume event re-syncs; not worth a
     * query round-trip on the key path.</p>
     *
     * @return the volume percent just sent, or -1 when not connected (caller shows no indicator)
     */
    public int adjustVolume(int deltaPercent) {
        if (mConnection == null || !mConnected) {
            return -1;
        }
        setVolumePercent(applyVolumeDelta(mVolumePercent, deltaPercent));
        return mVolumePercent;
    }

    /** Pure clamp to the 0-100 wire range (static for JVM tests). */
    static int clampVolumePercent(int volumePercent) {
        return Math.max(0, Math.min(100, volumePercent));
    }

    /** Pure delta application with the unknown-state baseline (static for JVM tests). */
    static int applyVolumeDelta(int currentPercent, int deltaPercent) {
        int base = currentPercent >= 0 ? currentPercent : VOLUME_BASELINE_PERCENT;
        return clampVolumePercent(base + deltaPercent);
    }

    // ---------------------------------------------------------------------------------
    // Auto-fallback: paired SmartTube, direct cast, unidentified apps, stock YouTube last
    // ---------------------------------------------------------------------------------

    /** Budget for launching the stock YouTube receiver and reading its Lounge identity. */
    private static final long FALLBACK_MDX_TIMEOUT_MS = 15_000;

    /**
     * Session failures can advance the route plan until receiver playback is proven.
     * BUFFERING and a Lounge bind alone do not prove that the requested video is playing.
     */
    private boolean mFallbackArmed;
    /**
     * Recommended sessions retain load-level fallback after playback succeeds, so a later live
     * or incompatible video can use the next receiver. Explicit picks have no remaining routes.
     */
    private boolean mFallbackSessionEnabled;
    /**
     * Identity of the mdx read a pending fallback is waiting on. Any explicit connect() or
     * disconnect() nulls it, so a user action always supersedes the automatic switch.
     */
    @Nullable
    private Object mFallbackToken;
    @Nullable private CastRoutePlan mRoutePlan;
    @Nullable private DialDiscovery mResolvingDial;


    /** A Lounge receiver has loaded our requested item but kept its previous paused state. */
    static boolean shouldAutoPlayLoungeLoad(@Nullable String pendingVideoId,
            @Nullable String reportedVideoId, int reportedState) {
        return pendingVideoId != null && pendingVideoId.equals(reportedVideoId)
                && reportedState != RemoteControlService.STATE_PLAYING;
    }

    /** Load-level fallback hook (session still alive). True = switch started, suppress the toast. */
    private boolean maybeStartFallbackForLoad(String reason) {
        CastRoutePlan plan = mRoutePlan;
        if (!mFallbackSessionEnabled || plan == null || !plan.hasNext()) {
            return false;
        }
        DlnaDebug.log("Load failed (" + reason + "), switching to the next route");
        mFallbackArmed = false;
        mFallbackSessionEnabled = false;
        startNextRoute(plan, reason);
        return true;
    }

    private void cancelRouteResolution() {
        mFallbackToken = null;
        if (mResolvingDial != null) mResolvingDial.stop();
        mResolvingDial = null;
    }

    /** Consume the next receiver without ever revisiting an already failed route. */
    private boolean startNextRoute(CastRoutePlan plan, @Nullable String reason) {
        cancelRouteResolution();
        mRoutePlan = null;
        mFallbackArmed = false;
        mFallbackSessionEnabled = false;
        teardown();
        if (!plan.hasNext()) {
            notifyConnectingState();
            if (reason != null) MessageHelpers.showMessage(mContext, reason);
            return false;
        }
        CastTarget target = plan.next();
        DlnaDebug.log("Cast: trying route " + target.getRoute() + " (" + target.getReceiverApp() + ")");
        if (reason != null) {
            MessageHelpers.showMessage(mContext, target.getReceiverApp() == CastTarget.ReceiverApp.SMARTTUBE
                    ? R.string.mobile_cast_trying_smarttube
                    : target.getRoute() == CastTarget.Route.CAST_V2
                    ? R.string.mobile_cast_trying_direct
                    : target.getRoute() == CastTarget.Route.DLNA
                    ? R.string.mobile_cast_trying_dlna
                    : target.getReceiverApp() == CastTarget.ReceiverApp.UNKNOWN
                    ? R.string.mobile_cast_trying_saved : R.string.mobile_cast_fallback_switching);
        }
        // Always launch the actual YouTube app for MDX, even if an older screen ID was cached.
        if (target.getRoute() != CastTarget.Route.LOUNGE_MDX && target.isConnectable()) {
            return connectResolved(target, plan);
        }
        Object token = new Object();
        mFallbackToken = token;
        notifyConnectingState();
        if (target.getRoute() == CastTarget.Route.LOUNGE_MDX && target.getCastHost() != null) {
            readCastScreenId(target,
                    new MdxScreenIdReader.Callback() {
                        @Override public void onScreenId(String screenId) {
                            mMainHandler.post(() -> {
                                if (mFallbackToken != token) return;
                                CastTarget resolved = target.withScreenId(screenId);
                                CastPrefs.addPairedScreen(mContext, resolved.getScreen(), CastTarget.ReceiverApp.YOUTUBE);
                                connectResolved(resolved, plan);
                            });
                        }
                        @Override public void onError(String detail) {
                            mMainHandler.post(() -> {
                                if (mFallbackToken == token) startNextRoute(plan,
                                        mContext.getString(R.string.mobile_cast_launch_failed));
                            });
                        }
                    });
        } else if (target.getRoute() == CastTarget.Route.LOUNGE_DIAL) {
            mResolvingDial = new DialDiscovery(mContext);
            mResolvingDial.launchYouTube(target, resolved -> {
                if (mFallbackToken != token) return;
                cancelRouteResolution();
                if (resolved != null && resolved.isConnectable()) connectResolved(resolved, plan);
                else startNextRoute(plan, mContext.getString(R.string.mobile_cast_launch_failed));
            });
        } else {
            return startNextRoute(plan, mContext.getString(R.string.mobile_cast_launch_failed));
        }
        return true;
    }

    void readCastScreenId(CastTarget target, MdxScreenIdReader.Callback callback) {
        MdxScreenIdReader.readScreenId(target.getCastHost(), target.getCastPort(),
                FALLBACK_MDX_TIMEOUT_MS, callback);
    }

    // ---------------------------------------------------------------------------------
    // Route B: Lounge receiver, including bounded readiness checks for automatic fallback
    // ---------------------------------------------------------------------------------

    private class LoungeConnection implements Connection {
        private final CastTarget mLoungeTarget;
        private Disposable mConnectAction;
        private Disposable mLoadAction;
        @Nullable private Runnable mReadyTimeout;
        @Nullable private String mExpectedPlaybackVideoId;
        @Nullable private String mReceiverVideoId;
        /** Cleared by the matching nowPlaying event; prevents old events starting a newer load. */
        @Nullable
        private String mPendingAutoPlayVideoId;

        LoungeConnection(CastTarget target) {
            mLoungeTarget = target;
        }

        @Override
        public void start() {
            CastSenderService sender = getSender();
            if (sender == null) {
                endSession("Lounge sender unavailable");
                return;
            }
            armReadyTimeout(15_000);
            // Long-lived stream; disposing it tears the Lounge session down (interface contract).
            mConnectAction = sender.connectObserve(mLoungeTarget.getScreen())
                    .subscribeOn(Schedulers.io())
                    .observeOn(AndroidSchedulers.mainThread())
                    .subscribe(
                            this::handleEvent,
                            error -> {
                                Log.e(TAG, "Cast session error: " + error);
                                if (isCurrent(this)) {
                                    endSession(error.getMessage());
                                }
                            },
                            () -> {
                                if (isCurrent(this)) {
                                    endSession(null);
                                }
                            });
        }

        /**
         * Stops playback on the TV FIRST, then tears the session down. Ordering matters -
         * disposing the session sets the sender's stopped flag, after which it refuses commands,
         * so the teardown waits for the stop POST (bounded by a timeout in case the TV is gone).
         *
         * <p>The Route B "phone can leave" property is untouched: it covers walking away or
         * killing the app (no disconnect runs, the TV keeps playing), not an explicit
         * Disconnect tap.</p>
         */
        @Override
        public void disconnect() {
            CastSenderService sender = mConnected ? getSender() : null;
            if (sender == null) {
                teardown();
                return;
            }
            mConnected = false; // refuse further transport commands while the stop is in flight
            RxHelper.execute(
                    sender.stopVideoObserve()
                            .subscribeOn(Schedulers.io())
                            .timeout(3, java.util.concurrent.TimeUnit.SECONDS)
                            .observeOn(AndroidSchedulers.mainThread())
                            .doFinally(CastSessionManager.this::teardown),
                    error -> Log.e(TAG, "Stop-on-disconnect failed (tearing down anyway): " + error));
        }

        @Override
        public void destroy() {
            cancelReadyTimeout();
            if (mLoadAction != null) mLoadAction.dispose();
            if (mConnectAction != null && !mConnectAction.isDisposed()) {
                mConnectAction.dispose(); // tears the session down sender-side
            }
            mConnectAction = null;
        }

        private void handleEvent(CastEvent event) {
            if (!isCurrent(this)) {
                return; // dead session (dispose raced an in-flight main-thread delivery)
            }
            switch (event.getType()) {
                case CastEvent.TYPE_CONNECTED:
                    cancelReadyTimeout();
                    handleConnected();
                    break;
                case CastEvent.TYPE_NOW_PLAYING:
                    boolean shouldAutoPlay = shouldAutoPlayLoungeLoad(mPendingAutoPlayVideoId,
                            event.getVideoId(), event.getState());
                    if (mPendingAutoPlayVideoId != null
                            && mPendingAutoPlayVideoId.equals(event.getVideoId())) {
                        mPendingAutoPlayVideoId = null;
                    }
                    if (!TextUtils.isEmpty(event.getVideoId())) {
                        mVideoId = event.getVideoId();
                        mReceiverVideoId = event.getVideoId();
                    }
                    applyTiming(event);
                    confirmPlayback(event);
                    notifyState();
                    // setPlaylist is not consistently autoplaying on the Philips receiver. A
                    // matching nowPlaying event is the reliable readiness signal: Play sent
                    // before it is silently ignored, while Play here starts immediately.
                    if (shouldAutoPlay) {
                        CastSessionManager.this.play();
                    }
                    break;
                case CastEvent.TYPE_STATE_CHANGE:
                    applyTiming(event);
                    confirmPlayback(event);
                    notifyState();
                    break;
                case CastEvent.TYPE_VOLUME_CHANGE:
                    // Lounge wire volume is absolute 0-100 - same scale as ours.
                    if (event.getVolume() >= 0) {
                        mVolumePercent = clampVolumePercent(event.getVolume());
                    }
                    break;
                case CastEvent.TYPE_DISCONNECTED:
                    endSession(event.getReason());
                    break;
                default:
                    break;
            }
        }

        private void confirmPlayback(CastEvent event) {
            if (event.getState() == RemoteControlService.STATE_PLAYING
                    && mExpectedPlaybackVideoId != null
                    && mExpectedPlaybackVideoId.equals(mReceiverVideoId)) {
                mFallbackArmed = false;
                cancelReadyTimeout();
                if (mLoadAction != null) mLoadAction.dispose();
            }
        }

        private void cancelReadyTimeout() {
            if (mReadyTimeout != null) mMainHandler.removeCallbacks(mReadyTimeout);
            mReadyTimeout = null;
        }

        private void armReadyTimeout(long delayMs) {
            cancelReadyTimeout();
            if (!mFallbackSessionEnabled) return;
            mReadyTimeout = () -> {
                if (isCurrent(this)) maybeStartFallbackForLoad(
                        mContext.getString(R.string.mobile_cast_receiver_no_playback));
            };
            mMainHandler.postDelayed(mReadyTimeout, delayMs);
        }

        private void applyTiming(CastEvent event) {
            long position = event.getPositionMs();
            long duration = event.getDurationMs();
            if (duration > 0) {
                mDurationMs = duration;
            }
            if (position >= 0) {
                mPositionMs = position;
                mPositionTimestamp = SystemClock.elapsedRealtime();
            }
            if (event.getState() >= 0) {
                mState = event.getState();
            }
        }

        @Override
        public void loadVideo(String videoId, long positionMs) {
            CastSenderService sender = getSender();
            if (sender != null) {
                if (mLoadAction != null) mLoadAction.dispose();
                mPendingAutoPlayVideoId = videoId;
                mExpectedPlaybackVideoId = videoId;
                mReceiverVideoId = null;
                armReadyTimeout(20_000);
                // Some YouTube/SmartTube Lounge receivers honor setPlaylist but preserve the
                // previous PAUSED state. Sequence an explicit play AFTER the load POST so a
                // Direct -> TV-app fallback (especially VOD -> live) actually starts without an
                // extra tap. The matching nowPlaying event above is the primary readiness path;
                // this delayed command is a safety net for receivers that omit that event.
                mLoadAction = sender.loadVideoObserve(videoId, positionMs)
                        .concatWith(sender.playObserve().delaySubscription(8, TimeUnit.SECONDS))
                        .subscribeOn(Schedulers.io())
                        .observeOn(AndroidSchedulers.mainThread())
                        .subscribe(ignored -> {}, error -> {
                            if (isCurrent(this) && videoId.equals(mExpectedPlaybackVideoId)) {
                                String reason = mContext.getString(R.string.mobile_cast_receiver_no_playback);
                                if (!maybeStartFallbackForLoad(reason)) MessageHelpers.showMessage(mContext, reason);
                            }
                        });
            }
        }

        @Override
        public void play() {
            CastSenderService sender = getSender();
            if (sender != null) {
                runCommand(sender.playObserve(), "play");
            }
        }

        @Override
        public void pause() {
            cancelReadyTimeout();
            if (mLoadAction != null) mLoadAction.dispose();
            mPendingAutoPlayVideoId = null;
            CastSenderService sender = getSender();
            if (sender != null) {
                runCommand(sender.pauseObserve(), "pause");
            }
        }

        @Override
        public void seekTo(long positionMs) {
            CastSenderService sender = getSender();
            if (sender != null) {
                runCommand(sender.seekToObserve(positionMs), "seekTo");
            }
        }

        @Override
        public void stopVideo() {
            cancelReadyTimeout();
            if (mLoadAction != null) mLoadAction.dispose();
            mPendingAutoPlayVideoId = null;
            CastSenderService sender = getSender();
            if (sender != null) {
                runCommand(sender.stopVideoObserve(), "stopVideo");
            }
        }

        @Override
        public void setVolume(int volumePercent) {
            CastSenderService sender = getSender();
            if (sender != null) {
                // setVolumeObserve takes absolute 0-100 (SenderCommand.setVolume javadoc).
                runCommand(sender.setVolumeObserve(volumePercent), "setVolume");
            }
        }

        void setSubtitle(String videoId, @Nullable String vssId, @Nullable String languageCode) {
            CastSenderService sender = getSender();
            if (sender != null) {
                runCommand(sender.setSubtitleObserve(videoId, vssId, languageCode),
                        "setSubtitlesTrack");
            }
        }

        private void runCommand(Observable<Void> command, String name) {
            // Fire-and-forget off the main thread; RxHelper supplies the error-swallowing subscriber.
            RxHelper.execute(
                    command.subscribeOn(Schedulers.io()),
                    error -> Log.e(TAG, "Cast command '" + name + "' failed: " + error));
        }
    }

    // ---------------------------------------------------------------------------------
    // Route A: Cast v2 connection (Default Media Receiver + phone-side proxy)
    // ---------------------------------------------------------------------------------

    /** A Route A load refused for an honest, user-readable reason (live stream, no avc1, ...). */
    private static final class DirectCastRefusedException extends RuntimeException {
        DirectCastRefusedException(String message) {
            super(message);
        }
    }

    /** What the io-thread prepare step hands the main thread: rewritten manifest + receiver metadata. */
    private static final class PreparedLoad {
        final byte[] mMpdBytes;
        @Nullable
        final String mTitle;

        PreparedLoad(byte[] mpdBytes, @Nullable String title) {
            mMpdBytes = mpdBytes;
            mTitle = title;
        }
    }

    /**
     * Map a Cast MEDIA_STATUS playerState onto the Lounge state model the overlay already speaks.
     *
     * <p>BUFFERING maps to STATE_PLAYING deliberately: the overlay's play/pause button reads
     * {@link #isPlayingOnTv()}, and a buffering TV showing a "play" button would invite a
     * double-toggle. Tradeoff: {@link #getPositionMs()} interpolates forward on STATE_PLAYING, so
     * the position drifts ahead during a stall - but {@link CastV2Session} polls MEDIA_STATUS
     * every 5s and each status rewrites the stored position, bounding the drift to &le;5s.</p>
     */
    static int mapCastV2PlayerState(@Nullable String playerState) {
        if ("PLAYING".equals(playerState) || "BUFFERING".equals(playerState)) {
            return RemoteControlService.STATE_PLAYING;
        }
        if ("PAUSED".equals(playerState)) {
            return RemoteControlService.STATE_PAUSED;
        }
        return RemoteControlService.STATE_IDLE; // "IDLE" + anything unknown
    }

    private class CastV2Connection implements Connection, CastV2Session.Listener {
        private final CastTarget mV2Target;
        private final CastProxyServer mProxy = new CastProxyServer();
        /** Guards session create-vs-destroy (start() runs on a worker, destroy() on main). */
        private final Object mSessionLock = new Object();
        @Nullable
        private CastV2Session mSession;
        private volatile boolean mDestroyed;
        /** Main-thread confined. Disposing it is the drop-stale half of the load serialization. */
        @Nullable
        private Disposable mLoadAction;
        /** videoId of the most recent load; a slower older chain's result is dropped by comparison. */
        @Nullable
        private volatile String mLoadVideoId;
        /** User's adaptive ceiling; 0 = Auto (MpdRewriter's universal 1080p ceiling). */
        private volatile int mVideoHeightCap;

        CastV2Connection(CastTarget target) {
            mV2Target = target;
        }

        @Override
        public void start() {
            // Off-main: proxy.start() binds a server socket. The CastV2Session itself is safe to
            // create/start from any thread (its channel does all network on its own threads).
            Thread starter = new Thread(() -> {
                String failure = null;
                try {
                    mProxy.start();
                } catch (IOException e) {
                    Log.e(TAG, "Cast proxy failed to start: " + e);
                    failure = mContext.getString(R.string.mobile_cast_direct_load_failed);
                }
                if (failure == null && mProxy.getBaseUrl() == null) {
                    // Bound but no LAN IPv4: the receiver could never reach us.
                    failure = mContext.getString(R.string.mobile_cast_direct_no_wifi);
                }
                if (failure != null) {
                    mProxy.stop();
                    String reason = failure;
                    mMainHandler.post(() -> {
                        if (isCurrent(this)) {
                            endSession(reason);
                        }
                    });
                    return;
                }
                synchronized (mSessionLock) {
                    if (mDestroyed) {
                        mProxy.stop(); // connect() raced us with a teardown - leave nothing running
                        return;
                    }
                    mSession = CastV2Session.forDefaultMediaReceiver(
                            mV2Target.getCastHost(), mV2Target.getCastPort(), this);
                    mSession.start();
                }
            }, "CastV2Connect");
            starter.setDaemon(true);
            starter.start();
        }

        /**
         * No stop-then-wait dance (contrast Lounge): {@link CastV2Session#close()} already sends
         * the receiver STOP, which closes the TV app outright - double playback is impossible.
         */
        @Override
        public void disconnect() {
            endSession(null); // endSession -> destroy() does the close+stop
        }

        @Override
        public void destroy() {
            mDestroyed = true;
            if (mLoadAction != null && !mLoadAction.isDisposed()) {
                mLoadAction.dispose();
            }
            mLoadAction = null;
            CastV2Session session;
            synchronized (mSessionLock) {
                session = mSession;
                mSession = null;
            }
            // Socket closes off-main; both calls are idempotent and safe on a dead peer.
            Thread closer = new Thread(() -> {
                if (session != null) {
                    session.close(); // receiver STOP + channel close - tears the TV app down
                }
                mProxy.stop();
            }, "CastV2Teardown");
            closer.setDaemon(true);
            closer.start();
        }

        // ---- CastV2Session.Listener (internal threads - hop to main, then guard) ----

        @Override
        public void onConnected() {
            mMainHandler.post(() -> {
                if (isCurrent(this)) {
                    // Same flow as Lounge TYPE_CONNECTED; the activity's onCastSessionStarted
                    // then calls loadVideo(videoId, positionMs) exactly like today.
                    handleConnected();
                }
            });
        }

        @Override
        public void onMediaStatus(String playerState, long positionMs, long durationMs) {
            mMainHandler.post(() -> {
                if (!isCurrent(this)) {
                    return;
                }
                if ("PLAYING".equals(playerState)) {
                    // Direct playback proven: a later CHANNEL/session failure is a real error,
                    // not fallback fodder. The separate session preference remains enabled for a
                    // later LOAD limitation (notably VOD -> live), where switching routes is the
                    // only way to honor the user's one-tap "just play it" choice.
                    mFallbackArmed = false;
                }
                mState = mapCastV2PlayerState(playerState);
                if (durationMs > 0) {
                    mDurationMs = durationMs;
                }
                if (positionMs >= 0) {
                    mPositionMs = positionMs;
                    mPositionTimestamp = SystemClock.elapsedRealtime();
                }
                notifyState();
            });
        }

        @Override
        public void onVolume(double level) {
            mMainHandler.post(() -> {
                if (isCurrent(this)) {
                    mVolumePercent = clampVolumePercent((int) Math.round(level * 100));
                }
            });
        }

        @Override
        public void onLaunchError(String reason) {
            postSessionEnd("Launch failed: " + reason);
        }

        @Override
        public void onLoadFailed(String type) {
            // Receiver rejected the LOAD (media error, session alive). Same handling as a local
            // load failure: toast - or, on a one-tap connect, the auto-fallback.
            mMainHandler.post(() -> {
                if (isCurrent(this)) {
                    failLoad(mContext.getString(R.string.mobile_cast_direct_load_failed));
                }
            });
        }

        @Override
        public void onChannelError(String reason) {
            // phoneFree=false is honest here: a dead channel IS a dead session (the TV has no
            // independent playback to keep going - it was streaming through the now-gone proxy).
            postSessionEnd(reason);
        }

        @Override
        public void onClosed() {
            postSessionEnd(null);
        }

        private void postSessionEnd(@Nullable String reason) {
            mMainHandler.post(() -> {
                if (isCurrent(this)) {
                    endSession(reason);
                }
            });
        }

        // ---- Load pipeline ----

        @Override
        public void loadVideo(String videoId, long positionMs) {
            // Serialize loads: dispose the previous chain (drop-stale) and remember which videoId
            // owns the slot. The proxy manifest swap happens on MAIN, after the staleness check -
            // doing it on io would let a slow old chain overwrite a newer video's manifest
            // (single-slot eviction rule, CLAUDE.md).
            if (mLoadAction != null && !mLoadAction.isDisposed()) {
                mLoadAction.dispose();
            }
            mLoadVideoId = videoId;
            mLoadAction = YouTubeServiceManager.instance().getMediaItemService()
                    .getFormatInfoObserve(videoId)
                    .subscribeOn(Schedulers.io())
                    .map(this::prepareLoad)
                    .observeOn(AndroidSchedulers.mainThread())
                    .subscribe(prepared -> {
                        if (!isCurrent(this) || !videoId.equals(mLoadVideoId)) {
                            return; // session died or a newer load took the slot
                        }
                        CastV2Session session;
                        synchronized (mSessionLock) {
                            session = mSession;
                        }
                        String manifestUrl = mProxy.getManifestUrl();
                        if (session == null || manifestUrl == null) {
                            failLoad(mContext.getString(R.string.mobile_cast_direct_no_wifi));
                            return;
                        }
                        mProxy.loadVideo(prepared.mMpdBytes);
                        session.load(manifestUrl, MpdRewriter.MIME_TYPE, prepared.mTitle,
                                null /* no thumb getter on MediaItemFormatInfo */,
                                Math.max(positionMs, 0));
                    }, error -> {
                        if (!isCurrent(this) || !videoId.equals(mLoadVideoId)) {
                            return;
                        }
                        Log.e(TAG, "Direct-cast load failed: " + error);
                        failLoad(error instanceof DirectCastRefusedException
                                ? error.getMessage()
                                : mContext.getString(R.string.mobile_cast_direct_load_failed));
                    });
        }

        /** io thread: fetch-independent policy checks + manifest rewrite. Throws to refuse. */
        private PreparedLoad prepareLoad(MediaItemFormatInfo formatInfo) throws IOException {
            // LIVE IS NOT SUPPORTED on Route A v1: segment tokens wrap complete VOD URLs; live
            // needs proxied HLS (post-v1). isLive() = live RIGHT NOW - a finished stream
            // (isLiveContent) demuxes as normal VOD and casts fine, so only isLive() refuses.
            if (formatInfo.isLive()) {
                throw new DirectCastRefusedException(
                        mContext.getString(R.string.mobile_cast_direct_live_unsupported));
            }
            String baseUrl = mProxy.getBaseUrl();
            if (baseUrl == null) {
                throw new DirectCastRefusedException(
                        mContext.getString(R.string.mobile_cast_direct_no_wifi));
            }
            InputStream mpdStream = formatInfo.createMpdStream();
            if (mpdStream == null) {
                throw new DirectCastRefusedException(
                        mContext.getString(R.string.mobile_cast_direct_incompatible));
            }
            MpdRewriter.Result result = MpdRewriter.rewrite(mpdStream, baseUrl, mVideoHeightCap);
            if (result.isEmpty() || !result.hasCompatibleVideo()) {
                // Covers isVideoDroppedForCompatibility (had video, none avc1) AND audio-only:
                // silently casting sound with a black screen would read as a bug, not a feature.
                throw new DirectCastRefusedException(
                        mContext.getString(R.string.mobile_cast_direct_incompatible));
            }
            return new PreparedLoad(result.getMpdBytes(), formatInfo.getTitle());
        }

        /**
         * A load failed but the SESSION is fine - push a non-playing state so the overlay's
         * optimistic "loading" read doesn't spin forever, then either auto-fallback (one-tap
         * connects, pre-playback) or surface the reason. State goes FIRST: the fallback path may
         * connect() a new session, and this session's state must not leak into it.
         */
        private void failLoad(String reason) {
            mState = RemoteControlService.STATE_IDLE;
            notifyState();
            if (!maybeStartFallbackForLoad(reason)) {
                MessageHelpers.showMessage(mContext, reason);
            }
        }

        // ---- Transport (optimistic local updates already applied by the manager wrappers) ----

        @Override
        public void play() {
            CastV2Session session = currentSession();
            if (session != null) {
                session.play();
            }
        }

        @Override
        public void pause() {
            CastV2Session session = currentSession();
            if (session != null) {
                session.pause();
            }
        }

        @Override
        public void seekTo(long positionMs) {
            CastV2Session session = currentSession();
            if (session != null) {
                session.seekTo(positionMs);
            }
        }

        @Override
        public void stopVideo() {
            CastV2Session session = currentSession();
            if (session != null) {
                session.stop();
            }
        }

        @Override
        public void setVolume(int volumePercent) {
            CastV2Session session = currentSession();
            if (session != null) {
                session.setVolume(volumePercent / 100d); // Cast wire scale is 0.0-1.0
            }
        }

        int getVideoHeightCap() {
            return mVideoHeightCap;
        }

        void setVideoHeightCap(int height) {
            mVideoHeightCap = height > 0
                    ? Math.min(height, MpdRewriter.MAX_VIDEO_HEIGHT) : 0;
        }

        @Nullable
        private CastV2Session currentSession() {
            synchronized (mSessionLock) {
                return mSession;
            }
        }
    }

    // ---------------------------------------------------------------------------------
    // Route C: DLNA / UPnP renderer (one stream relayed or remuxed by the phone)
    // ---------------------------------------------------------------------------------

    /**
     * What the io-thread prepare step hands the main thread. With {@link #mAudioUrl} null this is one
     * muxed MP4 ({@link #mUrl}); otherwise {@link #mUrl} is the video track and {@link #mAudioUrl} the
     * audio track, to be remuxed into an MPEG transport stream. {@link #mHeight} is the picked
     * video's height, {@link #mDurationMs} the video's length (-1 when unknown) and
     * {@link #mFormatInfo} the YouTube answer, kept so a quality change need not ask again.
     */
    private static final class PreparedDlnaLoad {
        final String mUrl;
        final String mMimeType;
        @Nullable
        final String mTitle;
        @Nullable
        final String mAudioUrl;
        final int mHeight;
        final long mDurationMs;
        final MediaItemFormatInfo mFormatInfo;

        PreparedDlnaLoad(String url, String mimeType, @Nullable String title, @Nullable String audioUrl,
                int height, long durationMs, MediaItemFormatInfo formatInfo) {
            mUrl = url;
            mMimeType = mimeType;
            mTitle = title;
            mAudioUrl = audioUrl;
            mHeight = height;
            mDurationMs = durationMs;
            mFormatInfo = formatInfo;
        }
    }

    /** Tallest adaptive video the TS remux picks on Auto: what a satellite receiver decodes comfortably. */
    private static final int REMUX_MAX_VIDEO_HEIGHT = 720;
    /** Tallest height the quality picker may ask the remux for. */
    private static final int REMUX_MAX_SELECTABLE_HEIGHT = 1080;

    /** Height of a progressive format, falling back to the classic itag table when the answer omits it. */
    static int progressiveHeight(int reportedHeight, @Nullable String itag) {
        if (reportedHeight > 0) {
            return reportedHeight;
        }
        if (itag == null) {
            return 0;
        }
        switch (itag) {
            case "37": return 1080;
            case "22": return 720;
            case "59":
            case "78": return 480;
            case "18": return 360;
            case "36": return 240;
            case "17": return 144;
            default: return 0;
        }
    }

    /**
     * The best muxed (audio + video) H.264 MP4 among the answer's progressive formats - itag 22
     * (720p) when offered, else 18 (360p). Adaptive formats are never candidates: a renderer fetching
     * one URL cannot join separate audio and video. Null when nothing qualifies.
     */
    @Nullable
    static MediaFormat pickProgressiveFormat(@Nullable List<MediaFormat> formats) {
        if (formats == null) {
            return null;
        }
        MediaFormat best = null;
        int bestHeight = -1;
        for (MediaFormat format : formats) {
            String mime = format.getMimeType();
            if (TextUtils.isEmpty(format.getUrl()) || mime == null || !mime.startsWith("video/mp4")) {
                continue;
            }
            if (mime.contains("codecs") && !mime.contains("avc1")) {
                continue; // H.264 only: what DLNA receivers reliably play
            }
            int height = progressiveHeight(format.getHeight(), format.getITag());
            if (height > bestHeight) {
                best = format;
                bestHeight = height;
            }
        }
        return best;
    }

    /**
     * The adaptive H.264 video track for the TS remux on Auto: the tallest {@code video/mp4} avc1
     * format with a URL at or below {@link #REMUX_MAX_VIDEO_HEIGHT}. Null when there is none.
     */
    @Nullable
    static MediaFormat pickAdaptiveVideo(@Nullable List<MediaFormat> formats) {
        return pickAdaptiveVideo(formats, REMUX_MAX_VIDEO_HEIGHT);
    }

    /**
     * The adaptive H.264 video track for the TS remux under a chosen ceiling: the tallest
     * {@code video/mp4} avc1 format with a URL at or below {@code maxHeight}; at equal height the one
     * with the lower frame rate (a 30 fps stream is far kinder to a set-top decoder than 60). When
     * nothing is at or below the ceiling, the shortest one on offer. Null when there is no avc1 video.
     */
    @Nullable
    static MediaFormat pickAdaptiveVideo(@Nullable List<MediaFormat> formats, int maxHeight) {
        if (formats == null) {
            return null;
        }
        MediaFormat best = null;
        int bestHeight = -1;
        MediaFormat smallest = null;
        int smallestHeight = Integer.MAX_VALUE;
        for (MediaFormat format : formats) {
            String mime = format.getMimeType();
            if (TextUtils.isEmpty(format.getUrl()) || mime == null || !mime.startsWith("video/mp4")
                    || !mime.contains("avc1")) {
                continue;
            }
            int height = format.getHeight();
            if (height <= 0) {
                continue;
            }
            if (height < smallestHeight || (height == smallestHeight && fpsOf(format) < fpsOf(smallest))) {
                smallest = format;
                smallestHeight = height;
            }
            if (height > maxHeight) {
                continue;
            }
            if (height > bestHeight || (height == bestHeight && fpsOf(format) < fpsOf(best))) {
                best = format;
                bestHeight = height;
            }
        }
        return best != null ? best : smallest;
    }

    private static int fpsOf(@Nullable MediaFormat format) {
        if (format == null) {
            return Integer.MAX_VALUE;
        }
        try {
            String fps = format.getFps();
            if (!TextUtils.isEmpty(fps)) {
                return (int) Math.round(Double.parseDouble(fps.trim()));
            }
        } catch (NumberFormatException e) {
            // unknown frame rate: treat it as ordinary
        }
        return 30;
    }

    /** Distinct heights of the adaptive avc1 video tracks the picker may offer, tallest first. */
    static List<Integer> adaptiveHeights(@Nullable List<MediaFormat> formats) {
        TreeSet<Integer> heights = new TreeSet<>(Collections.<Integer>reverseOrder());
        if (formats != null) {
            for (MediaFormat format : formats) {
                String mime = format.getMimeType();
                if (TextUtils.isEmpty(format.getUrl()) || mime == null || !mime.startsWith("video/mp4")
                        || !mime.contains("avc1")) {
                    continue;
                }
                int height = format.getHeight();
                if (height > 0 && height <= REMUX_MAX_SELECTABLE_HEIGHT) {
                    heights.add(height);
                }
            }
        }
        return new ArrayList<>(heights);
    }

    /**
     * The adaptive AAC audio track for the TS remux: always the video's ORIGINAL track, never a dub.
     * YouTube lists one {@code audio/mp4} format per language (auto-dubbed translations) and per
     * loudness variant (DRC, "stable volume"), all with similar itags, so "the first audio/mp4" could
     * be a translation. Each candidate is scored: tagged {@code acont=original} 3, untagged (a video
     * with a single track) 2, anything else (dubbed, unknown) 0, plus 1 for the plain itag 140; DRC
     * variants only count when nothing else exists. Ties keep the first one offered. Null when there
     * is no AAC track.
     */
    @Nullable
    static MediaFormat pickAdaptiveAudio(@Nullable List<MediaFormat> formats) {
        if (formats == null) {
            return null;
        }
        MediaFormat best = null;
        int bestScore = -1;
        MediaFormat drcFallback = null;
        for (MediaFormat format : formats) {
            String mime = format.getMimeType();
            if (TextUtils.isEmpty(format.getUrl()) || mime == null || !mime.startsWith("audio/mp4")) {
                continue;
            }
            if (format.isDrc()) {
                if (drcFallback == null) {
                    drcFallback = format;
                }
                continue;
            }
            String xtags = format.getXtags();
            String tags = xtags == null ? "" : xtags.toLowerCase(Locale.US);
            int score;
            if (tags.contains("acont=original")) {
                score = 3;
            } else if (tags.isEmpty()) {
                score = 2;
            } else {
                score = 0; // dubbed-auto, descriptive, or a tag we do not know: last resort
            }
            if ("140".equals(format.getITag())) {
                score += 1;
            }
            if (score > bestScore) {
                best = format;
                bestScore = score;
            }
        }
        return best != null ? best : drcFallback;
    }

    /** The answer's length in ms from its seconds string; -1 when missing or malformed. */
    static long parseLengthMs(@Nullable String seconds) {
        if (TextUtils.isEmpty(seconds)) {
            return -1;
        }
        try {
            long ms = Math.round(Double.parseDouble(seconds.trim()) * 1000);
            return ms > 0 ? ms : -1;
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    /** One line per offered URL format (itag, mime, height, has url) for the on-screen debug log. */
    private static String describeFormats(@Nullable List<MediaFormat> formats) {
        if (formats == null) {
            return "formats=null";
        }
        StringBuilder sb = new StringBuilder("formats=").append(formats.size());
        int shown = 0;
        for (MediaFormat format : formats) {
            if (shown++ >= 8) {
                sb.append(" ...");
                break;
            }
            sb.append(" [").append(format.getITag()).append(' ').append(format.getMimeType())
                    .append(' ').append(format.getHeight()).append('p')
                    .append(TextUtils.isEmpty(format.getUrl()) ? " nourl" : "").append(']');
        }
        return sb.toString();
    }

    /** The audio candidates, with the tags the pick goes by, for the debug log. */
    private static String describeAudio(@Nullable List<MediaFormat> formats) {
        if (formats == null) {
            return "audio=null";
        }
        StringBuilder sb = new StringBuilder("audio");
        int shown = 0;
        for (MediaFormat format : formats) {
            String mime = format.getMimeType();
            if (mime == null || !mime.startsWith("audio/")) {
                continue;
            }
            if (shown++ >= 8) {
                sb.append(" ...");
                break;
            }
            sb.append(" [").append(format.getITag()).append(' ').append(mime)
                    .append(" track=").append(format.getAudioTrackId())
                    .append(" xtags=").append(format.getXtags())
                    .append(format.isDrc() ? " drc" : "").append(']');
        }
        return sb.toString();
    }

    private class DlnaConnection implements Connection, DlnaSession.Listener {
        /** Playback state reported before this long after a load is the renderer still starting up. */
        private static final long LOAD_SETTLE_MS = 10_000;
        /** A burst of seek-bar releases becomes one restart of the stream. */
        private static final long SEEK_DEBOUNCE_MS = 200;
        /** After a restart the TV still reports the old clock for a moment: keep our own position. */
        private static final long POSITION_SETTLE_MS = 2_500;
        /** googlevideo URLs last about six hours; re-ask YouTube well before that. */
        private static final long FORMAT_MAX_AGE_MS = 3L * 60 * 60 * 1000;

        private final CastTarget mDlnaTarget;
        private final DlnaMediaServer mServer = new DlnaMediaServer();
        /** Guards session create-vs-destroy (start() runs on a worker, destroy() on main). */
        private final Object mSessionLock = new Object();
        @Nullable
        private DlnaSession mSession;
        private volatile boolean mDestroyed;
        /** Main-thread confined. Disposing it is the drop-stale half of the load serialization. */
        @Nullable
        private Disposable mLoadAction;
        /** videoId of the most recent load; a slower older chain's result is dropped by comparison. */
        @Nullable
        private volatile String mLoadVideoId;
        /** Main-thread confined: elapsedRealtime of the last loadVideo(). */
        private long mLoadStartedMs;

        // ---- quality / seeking state (main thread, except the cap which prepareLoad reads on io) ----
        /** User's quality ceiling; 0 = Auto (720p on the remux). */
        private volatile int mHeightCap;
        /** The YouTube answer for the current video, kept for quality changes. */
        @Nullable
        private MediaItemFormatInfo mFormatInfo;
        @Nullable
        private String mFormatInfoVideoId;
        private long mFormatInfoAtMs;
        /** Height of the video track the TV is playing, 0 when unknown. */
        private int mPlayingHeight;
        /** True while the TV plays the MPEG-TS remux: no length, no seeking on the TV's side. */
        private boolean mTsMode;
        @Nullable
        private String mMuxVideoUrl;
        @Nullable
        private String mMuxAudioUrl;
        @Nullable
        private String mMuxTitle;
        /** Length of the video in ms (the TS has none of its own); -1 when unknown. */
        private long mSourceDurationMs = -1;
        /** Where in the video the current TS stream began: the TV's clock counts from there. */
        private long mStreamOffsetMs;
        /** Until then the TV's reported position is stale (old stream) and is not used. */
        private long mIgnorePositionUntilMs;
        private long mPendingSeekMs = -1;
        private final Runnable mSeekRunnable = this::applyPendingSeek;

        DlnaConnection(CastTarget target) {
            mDlnaTarget = target;
            mServer.setStreamStartListener(mediaMs -> mMainHandler.post(() -> {
                if (isCurrent(DlnaConnection.this) && mTsMode) {
                    mStreamOffsetMs = mediaMs; // the real first keyframe, at or just before what we asked for
                }
            }));
        }

        @Override
        public void start() {
            DlnaDebug.log("DLNA connection starting for " + mDlnaTarget.getName());
            // Off-main: the relay binds a server socket.
            Thread starter = new Thread(() -> {
                String failure = null;
                try {
                    mServer.start();
                } catch (IOException e) {
                    Log.e(TAG, "DLNA relay failed to start: " + e);
                    DlnaDebug.log("DLNA: relay failed to start: " + e);
                    failure = mContext.getString(R.string.mobile_cast_dlna_unreachable);
                }
                if (failure == null && mServer.getMediaUrl() == null) {
                    // Bound but no LAN IPv4: the renderer could never reach us.
                    DlnaDebug.log("DLNA: phone has no LAN IPv4 address (is Wi-Fi on?)");
                    failure = mContext.getString(R.string.mobile_cast_direct_no_wifi);
                }
                if (failure != null) {
                    mServer.stop();
                    String reason = failure;
                    mMainHandler.post(() -> {
                        if (isCurrent(this)) {
                            endSession(reason);
                        }
                    });
                    return;
                }
                synchronized (mSessionLock) {
                    if (mDestroyed) {
                        mServer.stop(); // connect() raced us with a teardown - leave nothing running
                        return;
                    }
                    mSession = new DlnaSession(mDlnaTarget.getDlnaControlUrl(),
                            mDlnaTarget.getDlnaRenderingUrl(), this);
                    mSession.start();
                }
            }, "DlnaConnect");
            starter.setDaemon(true);
            starter.start();
        }

        /** Like Cast v2: destroy() sends AVTransport Stop, so double playback cannot happen. */
        @Override
        public void disconnect() {
            endSession(null);
        }

        @Override
        public void destroy() {
            mDestroyed = true;
            mMainHandler.removeCallbacks(mSeekRunnable);
            if (mLoadAction != null && !mLoadAction.isDisposed()) {
                mLoadAction.dispose();
            }
            mLoadAction = null;
            DlnaSession session;
            synchronized (mSessionLock) {
                session = mSession;
                mSession = null;
            }
            // The Stop is a network call: off-main. Both calls are idempotent and safe on a dead peer.
            Thread closer = new Thread(() -> {
                if (session != null) {
                    session.close();
                }
                mServer.stop();
            }, "DlnaTeardown");
            closer.setDaemon(true);
            closer.start();
        }

        // ---- DlnaSession.Listener (session thread - hop to main, then guard) ----

        @Override
        public void onConnected() {
            mMainHandler.post(() -> {
                if (isCurrent(this)) {
                    // Same flow as Lounge TYPE_CONNECTED; the activity's onCastSessionStarted
                    // then calls loadVideo(videoId, positionMs).
                    DlnaDebug.log("DLNA: session connected, app will now load the video");
                    handleConnected();
                } else {
                    DlnaDebug.log("DLNA: connected callback ignored (session already replaced)");
                }
            });
        }

        @Override
        public void onStatus(String playerState, long positionMs, long durationMs) {
            mMainHandler.post(() -> {
                if (!isCurrent(this)) {
                    return;
                }
                if ("IDLE".equals(playerState)
                        && SystemClock.elapsedRealtime() - mLoadStartedMs < LOAD_SETTLE_MS) {
                    return; // the renderer has not picked the new media up yet
                }
                if ("PLAYING".equals(playerState)) {
                    mFallbackArmed = false; // playback proven: a later failure is a real error
                }
                long position = positionMs;
                long duration = durationMs;
                if (mTsMode) {
                    // The TV's clock counts from where the stream began and the stream has no
                    // length: show video time, and the length YouTube gave.
                    duration = mSourceDurationMs;
                    position = positionMs >= 0 && SystemClock.elapsedRealtime() >= mIgnorePositionUntilMs
                            ? mStreamOffsetMs + positionMs : -1;
                }
                mState = mapCastV2PlayerState(playerState);
                if (duration > 0) {
                    mDurationMs = duration;
                }
                if (position >= 0) {
                    mPositionMs = position;
                    mPositionTimestamp = SystemClock.elapsedRealtime();
                }
                notifyState();
            });
        }

        @Override
        public void onVolume(int percent) {
            mMainHandler.post(() -> {
                if (isCurrent(this)) {
                    mVolumePercent = clampVolumePercent(percent);
                }
            });
        }

        @Override
        public void onLoadFailed(String detail) {
            mMainHandler.post(() -> {
                if (isCurrent(this)) {
                    DlnaDebug.log("DLNA: renderer refused the video: " + detail);
                    failLoad(mContext.getString(R.string.mobile_cast_dlna_load_failed));
                }
            });
        }

        @Override
        public void onClosed(@Nullable String reason) {
            mMainHandler.post(() -> {
                if (isCurrent(this)) {
                    DlnaDebug.log("DLNA: renderer connection closed: " + reason);
                    endSession("unreachable".equals(reason)
                            ? mContext.getString(R.string.mobile_cast_dlna_unreachable) : reason);
                }
            });
        }

        // ---- Load pipeline ----

        @Override
        public void loadVideo(String videoId, long positionMs) {
            startLoad(videoId, positionMs, null);
        }

        /**
         * Resolve (or, with {@code cached}, re-use) YouTube's answer, pick the streams for the current
         * quality ceiling and hand the TV the result, starting at {@code positionMs}.
         */
        private void startLoad(String videoId, long positionMs, @Nullable MediaItemFormatInfo cached) {
            DlnaDebug.log("DLNA: " + (cached != null ? "re-picking the streams for " : "resolving YouTube streams for ")
                    + videoId + " (quality cap " + (mHeightCap > 0 ? mHeightCap + "p" : "Auto") + ")");
            mMainHandler.removeCallbacks(mSeekRunnable);
            mPendingSeekMs = -1;
            if (mLoadAction != null && !mLoadAction.isDisposed()) {
                mLoadAction.dispose();
            }
            mLoadVideoId = videoId;
            mLoadStartedMs = SystemClock.elapsedRealtime();
            Observable<MediaItemFormatInfo> formatSource = cached != null
                    ? Observable.just(cached)
                    : YouTubeServiceManager.instance().getMediaItemService().getFormatInfoObserve(videoId);
            mLoadAction = formatSource
                    .subscribeOn(Schedulers.io())
                    .map(this::prepareLoad)
                    .observeOn(AndroidSchedulers.mainThread())
                    .subscribe(prepared -> {
                        if (!isCurrent(this) || !videoId.equals(mLoadVideoId)) {
                            return; // session died or a newer load took the slot
                        }
                        DlnaSession session;
                        synchronized (mSessionLock) {
                            session = mSession;
                        }
                        mFormatInfo = prepared.mFormatInfo;
                        mFormatInfoVideoId = videoId;
                        if (cached == null) {
                            mFormatInfoAtMs = SystemClock.elapsedRealtime();
                        }
                        mPlayingHeight = prepared.mHeight;
                        mSourceDurationMs = prepared.mDurationMs;
                        // Swap the relay's source on MAIN after the staleness check (single-slot rule).
                        if (prepared.mAudioUrl != null) {
                            mTsMode = true;
                            mMuxVideoUrl = prepared.mUrl;
                            mMuxAudioUrl = prepared.mAudioUrl;
                            mMuxTitle = prepared.mTitle;
                            mStreamOffsetMs = Math.max(positionMs, 0);
                            mIgnorePositionUntilMs = SystemClock.elapsedRealtime() + POSITION_SETTLE_MS;
                            mServer.setMuxSource(prepared.mUrl, prepared.mAudioUrl, Math.max(positionMs, 0));
                        } else {
                            mTsMode = false;
                            mMuxVideoUrl = null;
                            mMuxAudioUrl = null;
                            mServer.setSource(prepared.mUrl, prepared.mMimeType);
                        }
                        String mediaUrl = mServer.getMediaUrl();
                        if (session == null || mediaUrl == null) {
                            DlnaDebug.log("DLNA: cannot hand the TV a URL (session="
                                    + (session != null) + ", mediaUrl=" + mediaUrl + ")");
                            failLoad(mContext.getString(R.string.mobile_cast_direct_no_wifi));
                            return;
                        }
                        // A remuxed stream starts at the resume point itself: the TV is told position 0.
                        long tvPosition = prepared.mAudioUrl != null ? 0 : Math.max(positionMs, 0);
                        session.load(mediaUrl, prepared.mMimeType, prepared.mTitle, tvPosition);
                    }, error -> {
                        if (!isCurrent(this) || !videoId.equals(mLoadVideoId)) {
                            return;
                        }
                        Log.e(TAG, "DLNA load failed: " + error);
                        DlnaDebug.log("DLNA: resolving the video FAILED: " + error);
                        failLoad(error instanceof DirectCastRefusedException
                                ? error.getMessage()
                                : mContext.getString(R.string.mobile_cast_dlna_load_failed));
                    });
        }

        /** io thread: policy checks + pick the stream (muxed MP4, else video + audio to remux). Throws to refuse. */
        private PreparedDlnaLoad prepareLoad(MediaItemFormatInfo formatInfo) {
            List<MediaFormat> formats = formatInfo.getUrlFormats();
            DlnaDebug.log("DLNA: YouTube answered, live=" + formatInfo.isLive() + " " + describeFormats(formats));
            if (formatInfo.isLive()) {
                throw new DirectCastRefusedException(
                        mContext.getString(R.string.mobile_cast_direct_live_unsupported));
            }
            int cap = mHeightCap;
            long durationMs = parseLengthMs(formatInfo.getLengthSeconds());
            MediaFormat progressive = pickProgressiveFormat(formats);
            int progressiveH = progressive == null
                    ? 0 : progressiveHeight(progressive.getHeight(), progressive.getITag());
            List<MediaFormat> adaptive = formatInfo.getAdaptiveFormats();
            MediaFormat video = pickAdaptiveVideo(adaptive, cap > 0 ? cap : REMUX_MAX_VIDEO_HEIGHT);
            MediaFormat audio = pickAdaptiveAudio(adaptive);
            boolean remuxPossible = video != null && audio != null;
            // A muxed MP4 plays natively (the TV seeks it); it wins on Auto, and under a ceiling
            // whenever it fits and the remux would not give a taller picture.
            boolean progressiveFits = progressive != null && (cap == 0 || progressiveH <= cap);
            boolean useProgressive = progressiveFits
                    ? (cap == 0 || !remuxPossible || progressiveH >= video.getHeight())
                    : (progressive != null && !remuxPossible);
            if (useProgressive) {
                DlnaDebug.log("DLNA: picked muxed itag " + progressive.getITag() + " " + progressive.getMimeType()
                        + " " + progressive.getHeight() + "p");
                String mime = progressive.getMimeType();
                int semicolon = mime.indexOf(';');
                String mimeType = (semicolon > 0 ? mime.substring(0, semicolon) : mime).trim();
                return new PreparedDlnaLoad(progressive.getUrl(), mimeType, formatInfo.getTitle(), null,
                        progressiveH, durationMs, formatInfo);
            }
            // YouTube offers no single muxed MP4 (or not at this quality): remux the separate H.264 and AAC tracks into one TS.
            DlnaDebug.log("DLNA: no usable muxed MP4, trying to remux. Adaptive " + describeFormats(adaptive));
            DlnaDebug.log("DLNA: " + describeAudio(adaptive));
            if (!remuxPossible) {
                DlnaDebug.log("DLNA: no usable H.264 video + AAC audio pair (video=" + (video != null)
                        + ", audio=" + (audio != null) + ")");
                throw new DirectCastRefusedException(mContext.getString(R.string.mobile_cast_dlna_no_stream));
            }
            DlnaDebug.log("DLNA: remuxing video itag " + video.getITag() + " " + video.getHeight()
                    + "p + audio itag " + audio.getITag() + " (track " + audio.getAudioTrackId()
                    + ", xtags " + audio.getXtags() + ") into MPEG-TS");
            return new PreparedDlnaLoad(video.getUrl(), "video/mpeg", formatInfo.getTitle(), audio.getUrl(),
                    video.getHeight(), durationMs, formatInfo);
        }

        /** Same contract as the Cast v2 route: idle state first, then fallback or toast. */
        private void failLoad(String reason) {
            DlnaDebug.log("DLNA: load failed, showing: " + reason);
            mState = RemoteControlService.STATE_IDLE;
            notifyState();
            if (!maybeStartFallbackForLoad(reason)) {
                MessageHelpers.showMessage(mContext, reason);
            }
        }

        // ---- Quality ----

        int getHeightCap() {
            return mHeightCap;
        }

        void setHeightCap(int height) {
            mHeightCap = height > 0 ? Math.min(height, REMUX_MAX_SELECTABLE_HEIGHT) : 0;
        }

        int getPlayingHeight() {
            return mPlayingHeight;
        }

        /** Heights this video can be cast at (remux tracks plus a muxed MP4's), tallest first. */
        List<Integer> getAvailableHeights() {
            MediaItemFormatInfo info = mFormatInfo;
            if (info == null) {
                return Collections.emptyList();
            }
            TreeSet<Integer> heights = new TreeSet<>(Collections.<Integer>reverseOrder());
            heights.addAll(adaptiveHeights(info.getAdaptiveFormats()));
            MediaFormat progressive = pickProgressiveFormat(info.getUrlFormats());
            if (progressive != null) {
                int height = progressiveHeight(progressive.getHeight(), progressive.getITag());
                if (height > 0) {
                    heights.add(height);
                }
            }
            return new ArrayList<>(heights);
        }

        /** Restart the current video at {@code positionMs} under the (just changed) quality ceiling. */
        void reloadForQuality(long positionMs) {
            String videoId = mLoadVideoId;
            if (videoId == null) {
                return;
            }
            MediaItemFormatInfo cached = mFormatInfo;
            boolean fresh = cached != null && videoId.equals(mFormatInfoVideoId)
                    && SystemClock.elapsedRealtime() - mFormatInfoAtMs < FORMAT_MAX_AGE_MS;
            startLoad(videoId, positionMs, fresh ? cached : null);
        }

        // ---- Seeking on the MPEG-TS remux ----

        /** The TV cannot seek the remux, so (after a short debounce) a seek starts a new stream at the target. */
        private void scheduleTsSeek(long positionMs) {
            long target = Math.max(positionMs, 0);
            if (mSourceDurationMs > 0) {
                target = Math.min(target, Math.max(mSourceDurationMs - 2_000, 0));
            }
            mPendingSeekMs = target;
            // Keep the optimistic position the manager just set: the TV's old clock is stale from now on.
            mIgnorePositionUntilMs = SystemClock.elapsedRealtime() + SEEK_DEBOUNCE_MS + POSITION_SETTLE_MS;
            mMainHandler.removeCallbacks(mSeekRunnable);
            mMainHandler.postDelayed(mSeekRunnable, SEEK_DEBOUNCE_MS);
        }

        private void applyPendingSeek() {
            long target = mPendingSeekMs;
            mPendingSeekMs = -1;
            if (target < 0 || !isCurrent(this) || !mTsMode) {
                return;
            }
            reloadMux(target);
        }

        private void reloadMux(long positionMs) {
            String videoId = mLoadVideoId;
            String videoUrl = mMuxVideoUrl;
            String audioUrl = mMuxAudioUrl;
            if (videoId == null || videoUrl == null || audioUrl == null) {
                return;
            }
            if (SystemClock.elapsedRealtime() - mFormatInfoAtMs > FORMAT_MAX_AGE_MS) {
                startLoad(videoId, positionMs, null); // the stream URLs may have expired: ask YouTube again
                return;
            }
            DlnaSession session = currentSession();
            if (session == null) {
                return;
            }
            mLoadStartedMs = SystemClock.elapsedRealtime();
            mStreamOffsetMs = positionMs; // corrected when the relay reports the keyframe it began at
            mIgnorePositionUntilMs = mLoadStartedMs + POSITION_SETTLE_MS;
            mServer.setMuxSource(videoUrl, audioUrl, positionMs);
            String mediaUrl = mServer.getMediaUrl();
            if (mediaUrl == null) {
                failLoad(mContext.getString(R.string.mobile_cast_direct_no_wifi));
                return;
            }
            DlnaDebug.log("DLNA: seek to " + positionMs + " ms, starting a new stream there");
            session.load(mediaUrl, "video/mpeg", mMuxTitle, 0);
        }

        // ---- Transport (optimistic local updates already applied by the manager wrappers) ----

        @Override
        public void play() {
            DlnaSession session = currentSession();
            if (session != null) {
                session.play();
            }
        }

        @Override
        public void pause() {
            DlnaSession session = currentSession();
            if (session != null) {
                session.pause();
            }
        }

        @Override
        public void seekTo(long positionMs) {
            if (mTsMode) {
                scheduleTsSeek(positionMs);
                return;
            }
            DlnaSession session = currentSession();
            if (session != null) {
                session.seekTo(positionMs);
            }
        }

        @Override
        public void stopVideo() {
            DlnaSession session = currentSession();
            if (session != null) {
                session.stop();
            }
        }

        @Override
        public void setVolume(int volumePercent) {
            DlnaSession session = currentSession();
            if (session != null) {
                session.setVolume(volumePercent);
            }
        }

        @Nullable
        private DlnaSession currentSession() {
            synchronized (mSessionLock) {
                return mSession;
            }
        }
    }

    // ---------------------------------------------------------------------------------
    // Listeners
    // ---------------------------------------------------------------------------------

    public void addListener(Listener listener) {
        if (listener != null && !mListeners.contains(listener)) {
            mListeners.add(listener);
        }
    }

    public void removeListener(Listener listener) {
        mListeners.remove(listener);
    }

    // ---------------------------------------------------------------------------------
    // Notification actions (from CastSessionService)
    // ---------------------------------------------------------------------------------

    /** Play/pause toggle for the cast notification. */
    void togglePlayPauseFromNotification() {
        if (isPlayingOnTv()) {
            pause();
        } else {
            play();
        }
    }

    /** Start helper kept here so the service-start policy lives in one place. */
    static void startSessionService(Context context, Intent intent) {
        // Reached from the foreground (connect happens from the picker UI), so the FGS grant is
        // available; ContextCompat routes to startForegroundService on O+.
        ContextCompat.startForegroundService(context, intent);
    }
}
