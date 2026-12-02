package com.newtube.mobile.casting;

import android.content.Context;
import android.net.wifi.WifiManager;
import android.os.Handler;
import android.os.Looper;
import android.text.TextUtils;

import androidx.annotation.Nullable;

import com.liskovsoft.sharedutils.mylogger.Log;
import com.liskovsoft.sharedutils.okhttp.OkHttpManager;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;

/**
 * DLNA / UPnP MediaRenderer discovery: SSDP M-SEARCH, then one GET of each device description to
 * read the friendly name and the AVTransport / RenderingControl control URLs.
 *
 * <p>Same shape as {@link DialDiscovery}: a private worker thread, one short-lived probe thread per
 * answering device so rows appear incrementally, and listener callbacks posted to main. Devices
 * without an AVTransport service are not renderers and are dropped.</p>
 */
public class DlnaDiscovery {

    public interface Listener {
        /** A renderer was found (main thread). May fire per device, incrementally. */
        void onTargetFound(CastTarget target);
    }

    private static final String TAG = DlnaDiscovery.class.getSimpleName();

    private static final String SSDP_ADDRESS = "239.255.255.250";
    private static final int SSDP_PORT = 1900;
    /** Renderers answer one or the other; ask for both and de-duplicate by LOCATION. */
    private static final String[] SSDP_TARGETS = {
            "urn:schemas-upnp-org:device:MediaRenderer:1",
            "urn:schemas-upnp-org:service:AVTransport:1"
    };
    private static final int SSDP_MX = 3;
    private static final long COLLECT_WINDOW_MS = 5_000;
    private static final int RECEIVE_TIMEOUT_MS = 500;

    private final Context mContext;
    private final Handler mMainHandler = new Handler(Looper.getMainLooper());
    /** Short LAN timeouts: a dead IP must not stall discovery. */
    private final OkHttpClient mHttpClient;

    private volatile boolean mStopped;
    private Thread mWorker;
    private WifiManager.MulticastLock mMulticastLock;

    public DlnaDiscovery(Context context) {
        mContext = context.getApplicationContext();
        mHttpClient = OkHttpManager.instance().getClient().newBuilder()
                .connectTimeout(3, TimeUnit.SECONDS)
                .readTimeout(3, TimeUnit.SECONDS)
                .writeTimeout(3, TimeUnit.SECONDS)
                .build();
    }

    /** Begin a discovery round. Safe to call once per instance. */
    public void start(Listener listener) {
        mStopped = false;
        mWorker = new Thread(() -> runDiscovery(listener), "CastDlnaDiscovery");
        mWorker.setDaemon(true);
        mWorker.start();
    }

    /** Stop discovery (picker dismissed). Idempotent; silences late callbacks. */
    public void stop() {
        mStopped = true;
        Thread worker = mWorker;
        if (worker != null) {
            worker.interrupt();
        }
        mWorker = null;
    }

    private void runDiscovery(Listener listener) {
        acquireMulticastLock();
        Set<String> locations = new HashSet<>();
        DatagramSocket socket = null;
        try {
            socket = new DatagramSocket();
            socket.setSoTimeout(RECEIVE_TIMEOUT_MS);
            InetAddress group = InetAddress.getByName(SSDP_ADDRESS);
            sendSearches(socket, group);

            long start = System.currentTimeMillis();
            long deadline = start + COLLECT_WINDOW_MS;
            boolean resent = false;
            byte[] buffer = new byte[4096];
            while (!mStopped && System.currentTimeMillis() < deadline) {
                // Two rounds ~1s apart: SSDP is UDP and sleepy Wi-Fi radios eat the first packets.
                if (!resent && System.currentTimeMillis() > start + 1_000) {
                    resent = true;
                    try {
                        sendSearches(socket, group);
                    } catch (Exception e) {
                        // best-effort resend
                    }
                }
                DatagramPacket response = new DatagramPacket(buffer, buffer.length);
                try {
                    socket.receive(response);
                } catch (SocketTimeoutException e) {
                    continue;
                }
                String message = new String(response.getData(), response.getOffset(),
                        response.getLength(), StandardCharsets.UTF_8);
                String location = extractHeader(message, "LOCATION");
                if (!TextUtils.isEmpty(location) && locations.add(location)) {
                    Thread probe = new Thread(() -> probeDevice(location, listener), "CastDlnaProbe");
                    probe.setDaemon(true);
                    probe.start();
                }
            }
        } catch (Exception e) {
            Log.e(TAG, "SSDP discovery failed: " + e);
        } finally {
            if (socket != null) {
                socket.close();
            }
            releaseMulticastLock();
        }
    }

    private static void sendSearches(DatagramSocket socket, InetAddress group) throws java.io.IOException {
        for (String target : SSDP_TARGETS) {
            byte[] request = ("M-SEARCH * HTTP/1.1\r\n"
                    + "HOST: " + SSDP_ADDRESS + ":" + SSDP_PORT + "\r\n"
                    + "MAN: \"ssdp:discover\"\r\n"
                    + "MX: " + SSDP_MX + "\r\n"
                    + "ST: " + target + "\r\n"
                    + "\r\n").getBytes(StandardCharsets.UTF_8);
            socket.send(new DatagramPacket(request, request.length, group, SSDP_PORT));
        }
    }

    @Nullable
    private static String extractHeader(String message, String header) {
        for (String line : message.split("\r\n")) {
            int colon = line.indexOf(':');
            if (colon > 0 && header.equalsIgnoreCase(line.substring(0, colon).trim())) {
                return line.substring(colon + 1).trim();
            }
        }
        return null;
    }

    // ---------------------------------------------------------------------------------
    // Device description
    // ---------------------------------------------------------------------------------

    private void probeDevice(String location, Listener listener) {
        try {
            String xml;
            try (Response response = mHttpClient.newCall(new Request.Builder().url(location).build()).execute()) {
                if (!response.isSuccessful() || response.body() == null) {
                    return;
                }
                xml = response.body().string();
            }
            CastTarget target = parseDescription(location, xml);
            if (target != null && !mStopped) {
                mMainHandler.post(() -> {
                    if (!mStopped) listener.onTargetFound(target);
                });
            }
        } catch (Exception e) {
            Log.e(TAG, "DLNA probe failed for " + location + ": " + e);
        }
    }

    /** A renderer target from a device description, or null when it has no AVTransport service. */
    @Nullable
    static CastTarget parseDescription(String location, String xml) {
        if (TextUtils.isEmpty(xml)) {
            return null;
        }
        String urlBase = DialDiscovery.extractTag(xml, "URLBase");
        String base = TextUtils.isEmpty(urlBase) ? location : urlBase;
        String avTransport = null;
        String renderingControl = null;
        Matcher services = Pattern.compile("<service(?:\\s[^>]*)?>(.*?)</service>",
                Pattern.CASE_INSENSITIVE | Pattern.DOTALL).matcher(xml);
        while (services.find()) {
            String block = services.group(1);
            String type = DialDiscovery.extractTag(block, "serviceType");
            String control = DialDiscovery.extractTag(block, "controlURL");
            if (type == null || TextUtils.isEmpty(control)) {
                continue;
            }
            if (avTransport == null && type.contains(":service:AVTransport:")) {
                avTransport = resolve(base, control);
            } else if (renderingControl == null && type.contains(":service:RenderingControl:")) {
                renderingControl = resolve(base, control);
            }
        }
        if (avTransport == null) {
            return null;
        }
        String host = hostOf(location);
        String name = DialDiscovery.extractTag(xml, "friendlyName");
        if (TextUtils.isEmpty(name)) {
            name = host != null ? host : location;
        }
        return CastTarget.fromDlna(name, host, avTransport, renderingControl);
    }

    private static String resolve(String base, String path) {
        try {
            return new URI(base).resolve(path).toString();
        } catch (Exception e) {
            return path;
        }
    }

    @Nullable
    private static String hostOf(String url) {
        try {
            return URI.create(url).getHost();
        } catch (Exception e) {
            return null;
        }
    }

    private void acquireMulticastLock() {
        try {
            WifiManager wifi = (WifiManager) mContext.getSystemService(Context.WIFI_SERVICE);
            if (wifi != null) {
                mMulticastLock = wifi.createMulticastLock("MeeTubeCastDlna");
                mMulticastLock.setReferenceCounted(false);
                mMulticastLock.acquire();
            }
        } catch (Exception e) {
            Log.e(TAG, "MulticastLock acquire failed: " + e);
        }
    }

    private void releaseMulticastLock() {
        try {
            if (mMulticastLock != null && mMulticastLock.isHeld()) {
                mMulticastLock.release();
            }
        } catch (Exception e) {
            // ignore
        }
        mMulticastLock = null;
    }
}
