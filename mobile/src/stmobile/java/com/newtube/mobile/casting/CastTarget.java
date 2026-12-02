package com.newtube.mobile.casting;

import androidx.annotation.Nullable;
import com.liskovsoft.mediaserviceinterfaces.data.CastScreen;

/** One receiver route. CastDeviceRegistry keeps all routes belonging to the same physical TV. */
public final class CastTarget {
    public enum Route { LOUNGE_DIAL, LOUNGE_MANUAL, LOUNGE_MDX, CAST_V2, DLNA }

    /** Pairing codes do not identify the app. UNKNOWN includes all legacy pairings. */
    public enum ReceiverApp { UNKNOWN, SMARTTUBE, YOUTUBE }

    private final Route mRoute;
    private final String mName;
    private final ReceiverApp mReceiverApp;
    @Nullable private final CastScreen mScreen;
    @Nullable private final String mDialAppUrl;
    @Nullable private final String mDialLocation;
    @Nullable private final String mCastHost;
    private final int mCastPort;
    @Nullable private final String mDlnaControlUrl;
    @Nullable private final String mDlnaRenderingUrl;

    private CastTarget(Route route, String name, ReceiverApp app, @Nullable CastScreen screen,
                       @Nullable String appUrl, @Nullable String location, @Nullable String host, int port,
                       @Nullable String dlnaControlUrl, @Nullable String dlnaRenderingUrl) {
        mRoute = route;
        mName = name;
        mReceiverApp = app;
        mScreen = screen;
        mDialAppUrl = appUrl;
        mDialLocation = location;
        mCastHost = host;
        mCastPort = port;
        mDlnaControlUrl = dlnaControlUrl;
        mDlnaRenderingUrl = dlnaRenderingUrl;
    }

    public static CastTarget fromDial(String name, @Nullable String screenId, String appUrl, String location) {
        return new CastTarget(Route.LOUNGE_DIAL, name, ReceiverApp.YOUTUBE,
                empty(screenId) ? null : new CastScreen(screenId, name), appUrl, location, null, -1, null, null);
    }

    public static CastTarget fromPairedScreen(CastScreen screen) {
        return fromPairedScreen(screen, ReceiverApp.UNKNOWN);
    }

    public static CastTarget fromPairedScreen(CastScreen screen, ReceiverApp app) {
        return new CastTarget(Route.LOUNGE_MANUAL, screen.getName(), app, screen, null, null, null, -1, null, null);
    }

    public static CastTarget fromCastDevice(String name, String host, int port) {
        return new CastTarget(Route.CAST_V2, name, ReceiverApp.UNKNOWN, null, null, null, host, port, null, null);
    }

    /** Requires a Cast launch/read before its Lounge session can connect. */
    public static CastTarget fromCastDeviceYouTubeApp(String name, String host, int port) {
        return new CastTarget(Route.LOUNGE_MDX, name, ReceiverApp.YOUTUBE, null, null, null, host, port, null, null);
    }

    /**
     * A DLNA / UPnP MediaRenderer. {@code host} is stored as the cast host so the registry groups it
     * with a Chromecast or YouTube receiver at the same address.
     */
    public static CastTarget fromDlna(String name, @Nullable String host, String avTransportUrl,
                                      @Nullable String renderingControlUrl) {
        return new CastTarget(Route.DLNA, name, ReceiverApp.UNKNOWN, null, null, null, host, -1,
                avTransportUrl, renderingControlUrl);
    }

    public Route getRoute() { return mRoute; }
    public String getName() { return mName; }
    public ReceiverApp getReceiverApp() { return mReceiverApp; }
    public boolean isAdFree() { return mRoute == Route.CAST_V2 || mRoute == Route.DLNA || mReceiverApp == ReceiverApp.SMARTTUBE; }
    /** Direct cast and DLNA both stream through the phone, so the phone cannot leave. */
    public boolean isPhoneFree() { return mRoute != Route.CAST_V2 && mRoute != Route.DLNA; }
    @Nullable public CastScreen getScreen() { return mScreen; }
    @Nullable public String getDialAppUrl() { return mDialAppUrl; }
    @Nullable public String getDialLocation() { return mDialLocation; }
    @Nullable public String getCastHost() { return mCastHost; }
    public int getCastPort() { return mCastPort; }
    @Nullable public String getDlnaControlUrl() { return mDlnaControlUrl; }
    @Nullable public String getDlnaRenderingUrl() { return mDlnaRenderingUrl; }

    public boolean isConnectable() {
        if (mRoute == Route.CAST_V2) return !empty(mCastHost);
        if (mRoute == Route.DLNA) return !empty(mDlnaControlUrl);
        return mScreen != null && !empty(mScreen.getScreenId());
    }

    public CastTarget withScreenId(String screenId) {
        return new CastTarget(mRoute, mName, mReceiverApp, new CastScreen(screenId, mName),
                mDialAppUrl, mDialLocation, mCastHost, mCastPort, mDlnaControlUrl, mDlnaRenderingUrl);
    }

    public CastTarget withReceiverApp(ReceiverApp app) {
        return new CastTarget(mRoute, mName, app, mScreen, mDialAppUrl, mDialLocation, mCastHost, mCastPort,
                mDlnaControlUrl, mDlnaRenderingUrl);
    }

    /** Route identity, independent of display names; two receiver apps retain their own IDs. */
    public String getDedupeKey() {
        if (mRoute == Route.CAST_V2 || mRoute == Route.LOUNGE_MDX || mRoute == Route.DLNA) {
            return mRoute + ":" + mCastHost;
        }
        if (mScreen != null && !empty(mScreen.getScreenId())) return "screen:" + mScreen.getScreenId();
        return "dial:" + mDialLocation;
    }

    @Nullable String getDeviceHost() {
        if (!empty(mCastHost)) return mCastHost;
        try {
            return mDialLocation == null ? null : java.net.URI.create(mDialLocation).getHost();
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static boolean empty(@Nullable String value) { return value == null || value.isEmpty(); }
}
