package com.newtube.mobile.casting;

import androidx.annotation.Nullable;

import com.liskovsoft.sharedutils.mylogger.Log;
import com.liskovsoft.sharedutils.okhttp.OkHttpManager;
import com.newtube.mobile.casting.proxy.CastProxyServer;
import com.newtube.mobile.casting.proxy.SegmentToken;

import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import okhttp3.Request;
import okhttp3.Response;

/**
 * Phone-side relay for ONE video (DLNA route). A DLNA renderer cannot fetch googlevideo itself
 * (IP-bound URLs, player identity, expiry), so it is given a LAN URL on this server instead and the
 * phone serves the bytes. Two modes, set by the last source call:
 *
 * <ul>
 *   <li>{@link #setSource}: a single muxed progressive MP4, relayed byte for byte. HEAD is answered
 *       from a 1-byte ranged GET (googlevideo does not reliably accept HEAD). The TV seeks it itself
 *       with byte ranges.</li>
 *   <li>{@link #setMuxSource}: separate YouTube video + audio tracks, remuxed on the fly into one
 *       MPEG transport stream by {@link DlnaTsMuxer} (YouTube no longer offers a muxed MP4). The TV
 *       cannot seek that stream, so a seek or a quality change is a new {@code setMuxSource} at the
 *       wanted position (a new URL, so the previous stream is cancelled).</li>
 * </ul>
 *
 * <p>Single slot, like {@code CastProxyServer}'s manifest. Because there is exactly one video, the
 * request path is NOT matched: whatever path a renderer asks for gets the current video. The inbound
 * {@code Range} header passes through to upstream UNCHANGED in MP4 mode and is never copied into the
 * query string (the GOOGLEVIDEO_RANGE_QUERY post-mortem in HANDOFF.md).</p>
 *
 * <p>Debug page: {@code GET /log} always returns the DLNA debug trail as plain text, and any request
 * made while NO video is set gets a 404 whose body is that same trail.</p>
 *
 * <p>Unauthenticated on the LAN by design (a renderer cannot present credentials). It only ever
 * relays URLs it was given, and they must be YouTube hosts.</p>
 */
final class DlnaMediaServer {
    private static final String TAG = DlnaMediaServer.class.getSimpleName();

    /** Told where in the video a remuxed stream really began (its first keyframe). */
    interface StreamStartListener {
        /** Any thread. Only fired for the current source: a superseded stream stays silent. */
        void onStreamStart(long mediaMs);
    }

    /** Keep in sync with CastProxyServer.DEFAULT_USER_AGENT: the URLs are tied to the fetching identity. */
    private static final String USER_AGENT =
            "Mozilla/5.0 (Linux; Android 12) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36";
    private static final String DLNA_HEADERS =
            "transferMode.dlna.org: Streaming\r\n"
                    + "contentFeatures.dlna.org: DLNA.ORG_OP=01;DLNA.ORG_CI=0;DLNA.ORG_FLAGS=01700000000000000000000000000000\r\n";
    /** A live-style stream: no byte seeking, not time seekable. */
    private static final String DLNA_HEADERS_TS =
            "transferMode.dlna.org: Streaming\r\n"
                    + "contentFeatures.dlna.org: DLNA.ORG_OP=00;DLNA.ORG_CI=0;DLNA.ORG_FLAGS=01700000000000000000000000000000\r\n";
    private static final int POOL_SIZE = 4;
    private static final int SOCKET_TIMEOUT_MS = 30_000;
    private static final int COPY_BUFFER_BYTES = 64 * 1024;
    private static final int MAX_LINE_BYTES = 8192;

    private final Set<Socket> mOpenSockets = Collections.newSetFromMap(new ConcurrentHashMap<>());
    private final AtomicInteger mThreadIndex = new AtomicInteger();
    private final AtomicInteger mSourceVersion = new AtomicInteger();

    private volatile ServerSocket mServerSocket;
    private volatile ExecutorService mPool;
    private volatile boolean mStopped;
    @Nullable private volatile String mSource;
    /** Non-null in remux mode: the audio track that goes with {@link #mSource} (the video track). */
    @Nullable private volatile String mAudioSource;
    private volatile long mStartMs;
    private volatile String mMimeType = "video/mp4";
    @Nullable private volatile StreamStartListener mStartListener;

    /** Binds a random free port on all interfaces and starts accepting. */
    synchronized void start() throws IOException {
        if (mServerSocket != null) {
            return;
        }
        mStopped = false;
        mServerSocket = new ServerSocket(0);
        mPool = Executors.newFixedThreadPool(POOL_SIZE, runnable -> {
            Thread thread = new Thread(runnable, "DlnaRelay-" + mThreadIndex.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
        Thread accept = new Thread(this::acceptLoop, "DlnaRelayAccept");
        accept.setDaemon(true);
        accept.start();
        DlnaDebug.log("DLNA relay listening on " + CastProxyServer.getLocalIpv4() + ":"
                + mServerSocket.getLocalPort() + "  (open /log there in a browser)");
    }

    synchronized void stop() {
        mStopped = true;
        ServerSocket server = mServerSocket;
        mServerSocket = null;
        closeQuietly(server);
        ExecutorService pool = mPool;
        mPool = null;
        if (pool != null) {
            pool.shutdownNow();
        }
        for (Socket socket : mOpenSockets) {
            closeQuietly(socket);
        }
        mOpenSockets.clear();
        mSource = null;
        mAudioSource = null;
    }

    /** Listener for the real start of each remuxed stream (see {@link StreamStartListener}). */
    void setStreamStartListener(@Nullable StreamStartListener listener) {
        mStartListener = listener;
    }

    /** MP4 mode: relay this single muxed progressive MP4. */
    void setSource(String upstreamUrl, String mimeType) {
        mMimeType = mimeType;
        mAudioSource = null;
        mStartMs = 0;
        mSource = upstreamUrl;
        mSourceVersion.incrementAndGet();
        DlnaDebug.log("DLNA relay source set: " + hostOf(upstreamUrl) + " (" + mimeType + ")");
        runSelfTest();
    }

    /**
     * Remux mode: join these two YouTube tracks into one MPEG-TS stream; start near {@code startMs}.
     * Every call is a new source (a new URL from {@link #getMediaUrl}) and cancels the stream the
     * previous call set up.
     */
    void setMuxSource(String videoUrl, String audioUrl, long startMs) {
        mMimeType = "video/mpeg";
        mAudioSource = audioUrl;
        mStartMs = Math.max(startMs, 0);
        mSource = videoUrl;
        mSourceVersion.incrementAndGet();
        DlnaDebug.log("DLNA relay MPEG-TS remux set: video " + hostOf(videoUrl) + ", audio " + hostOf(audioUrl)
                + ", from " + mStartMs + " ms");
    }

    /**
     * LAN URL for the current source, or null when stopped / off Wi-Fi. A fresh path per source so a
     * renderer that caches by URL never replays the previous video.
     */
    @Nullable
    String getMediaUrl() {
        ServerSocket server = mServerSocket;
        String ip = CastProxyServer.getLocalIpv4();
        if (server == null || ip == null) {
            return null;
        }
        String extension = mAudioSource != null ? ".ts" : ".mp4";
        return "http://" + ip + ":" + server.getLocalPort() + "/v" + mSourceVersion.get() + extension;
    }

    /**
     * MP4 mode only: ask our own relay for the first two bytes over a raw socket and log the status
     * line, so "is the relay serving the video?" is answered independently of the TV.
     */
    private void runSelfTest() {
        ServerSocket server = mServerSocket;
        String ip = CastProxyServer.getLocalIpv4();
        if (server == null || ip == null) {
            DlnaDebug.log("DLNA relay self-test skipped: no server or no LAN address");
            return;
        }
        int port = server.getLocalPort();
        int version = mSourceVersion.get();
        Thread test = new Thread(() -> {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress(ip, port), 4_000);
                socket.setSoTimeout(15_000);
                String request = "GET /v" + version + ".mp4 HTTP/1.1\r\n"
                        + "Host: " + ip + ":" + port + "\r\n"
                        + "Range: bytes=0-1\r\n"
                        + "Connection: close\r\n\r\n";
                socket.getOutputStream().write(request.getBytes(StandardCharsets.ISO_8859_1));
                socket.getOutputStream().flush();
                String status = readLine(socket.getInputStream());
                DlnaDebug.log("DLNA relay SELF-TEST on " + ip + ":" + port + " -> " + status);
            } catch (IOException e) {
                DlnaDebug.log("DLNA relay SELF-TEST FAILED on " + ip + ":" + port + ": " + e);
            }
        }, "DlnaRelaySelfTest");
        test.setDaemon(true);
        test.start();
    }

    // ---------------------------------------------------------------------------------

    private void acceptLoop() {
        ServerSocket server = mServerSocket;
        while (!mStopped && server != null && !server.isClosed()) {
            try {
                Socket socket = server.accept();
                ExecutorService pool = mPool;
                if (pool == null) {
                    closeQuietly(socket);
                    break;
                }
                pool.execute(() -> handle(socket));
            } catch (IOException e) {
                if (!mStopped) {
                    Log.e(TAG, "accept failed: " + e);
                    DlnaDebug.log("DLNA relay accept failed: " + e);
                }
                break;
            }
        }
    }

    private void handle(Socket socket) {
        mOpenSockets.add(socket);
        try {
            socket.setSoTimeout(SOCKET_TIMEOUT_MS);
            socket.setTcpNoDelay(true);
            InputStream in = socket.getInputStream();
            OutputStream out = socket.getOutputStream();

            String requestLine = readLine(in);
            if (requestLine == null || requestLine.isEmpty()) {
                return;
            }
            String[] parts = requestLine.split(" ");
            if (parts.length < 3) {
                simple(out, 400, "malformed request line");
                return;
            }
            Map<String, String> headers = readHeaders(in);
            if (headers == null) {
                simple(out, 400, "malformed headers");
                return;
            }
            String method = parts[0];
            String path = parts[1];
            if (path.startsWith("/log")) {
                // The debug page: read the whole trail from any browser on the Wi-Fi.
                simple(out, 200, "MeeTube DLNA debug log (newest last)\n\n" + DlnaDebug.dump());
                return;
            }
            DlnaDebug.log("TV asked: " + method + " " + path + " range=" + headers.get("range")
                    + " from " + socket.getInetAddress().getHostAddress());
            DlnaDebug.trace("DLNA relay request headers: " + headers);
            if (!method.equals("GET") && !method.equals("HEAD")) {
                simple(out, 405, "only GET/HEAD");
                return;
            }
            String source = mSource;
            if (source == null) {
                DlnaDebug.log("DLNA relay: 404, no video set on the relay for " + path);
                simple(out, 404, "No video is set on the relay yet, so there is nothing to serve.\n"
                        + "The log below shows why the app never handed it a video.\n\n" + DlnaDebug.dump());
                return;
            }
            if (!SegmentToken.isAllowedUpstream(source)) {
                DlnaDebug.log("DLNA relay: 403 upstream host not allowed: " + hostOf(source));
                simple(out, 403, "upstream host not allowed");
                return;
            }
            String audio = mAudioSource;
            if (audio != null) {
                if (!SegmentToken.isAllowedUpstream(audio)) {
                    DlnaDebug.log("DLNA relay: 403 upstream audio host not allowed: " + hostOf(audio));
                    simple(out, 403, "upstream host not allowed");
                    return;
                }
                serveTs(out, source, audio, mStartMs, method.equals("HEAD"));
                return;
            }
            if (!path.startsWith("/v") || !path.endsWith(".mp4")) {
                // One video per relay, so any path gets it; just note that the TV asked for another.
                DlnaDebug.log("DLNA relay: unexpected path " + path + ", serving the current video");
            }
            if (method.equals("HEAD")) {
                relayHead(out, source);
            } else {
                relay(out, source, headers.get("range"));
            }
        } catch (IOException e) {
            Log.d(TAG, "connection dropped: " + e); // renderers abort ranged reads constantly
            DlnaDebug.trace("DLNA relay connection dropped: " + e);
        } catch (Exception e) {
            Log.e(TAG, "handler error: " + e);
            DlnaDebug.log("DLNA relay handler error: " + e);
        } finally {
            mOpenSockets.remove(socket);
            closeQuietly(socket);
        }
    }

    /**
     * Remux mode: answer with a transport stream of unknown length that ends when the video does (or
     * when the TV closes the connection, or a newer source replaces this one). A Range header is
     * ignored on purpose: the stream is not seekable, so every request starts at the resume point.
     */
    private void serveTs(OutputStream out, String videoUrl, String audioUrl, long startMs, boolean headOnly)
            throws IOException {
        String head = "HTTP/1.1 200 OK\r\n"
                + "Content-Type: video/mpeg\r\n"
                + DLNA_HEADERS_TS
                + "Connection: close\r\n\r\n";
        out.write(head.getBytes(StandardCharsets.ISO_8859_1));
        out.flush();
        if (headOnly) {
            DlnaDebug.log("DLNA relay: HEAD answered for the MPEG-TS stream");
            return;
        }
        final int version = mSourceVersion.get();
        DlnaTsMuxer.Callbacks callbacks = new DlnaTsMuxer.Callbacks() {
            @Override
            public void onStreamStart(long mediaMs) {
                StreamStartListener listener = mStartListener;
                if (listener != null && version == mSourceVersion.get()) {
                    listener.onStreamStart(mediaMs);
                }
            }

            @Override
            public boolean isCancelled() {
                return mStopped || version != mSourceVersion.get();
            }
        };
        DlnaDebug.log("DLNA relay: remuxing to MPEG-TS for the TV");
        BufferedOutputStream buffered = new BufferedOutputStream(out, COPY_BUFFER_BYTES);
        try {
            new DlnaTsMuxer(OkHttpManager.instance().getStreamingClient(), USER_AGENT,
                    videoUrl, audioUrl, startMs, callbacks).run(buffered);
            buffered.flush();
            DlnaDebug.log("DLNA relay: MPEG-TS stream finished");
        } catch (IOException e) {
            DlnaDebug.log("DLNA relay: MPEG-TS stream stopped: " + e.getMessage());
        } catch (RuntimeException e) {
            Log.e(TAG, "TS remux crashed: " + e);
            DlnaDebug.log("DLNA relay: MPEG-TS remux CRASHED: " + e);
        }
    }

    /**
     * Answer a HEAD without sending HEAD upstream: ask for the first byte and report the total size.
     * The renderer gets 200 + Content-Length + Accept-Ranges, which is all a probe needs.
     */
    private void relayHead(OutputStream out, String upstreamUrl) throws IOException {
        Request request = new Request.Builder().url(upstreamUrl)
                .header("User-Agent", USER_AGENT)
                .header("Accept-Encoding", "identity")
                .header("Range", "bytes=0-0")
                .build();
        Response upstream;
        try {
            upstream = OkHttpManager.instance().getStreamingClient().newCall(request).execute();
        } catch (IOException e) {
            Log.e(TAG, "upstream HEAD probe failed: " + e);
            DlnaDebug.log("DLNA relay: upstream probe FAILED: " + e);
            simple(out, 502, "upstream fetch failed");
            return;
        }
        try {
            int code = upstream.code();
            String total = null;
            String contentRange = upstream.header("Content-Range");
            if (contentRange != null) {
                int slash = contentRange.lastIndexOf('/');
                if (slash >= 0) {
                    total = contentRange.substring(slash + 1).trim();
                }
            }
            if (total == null || "*".equals(total)) {
                total = upstream.header("Content-Length");
            }
            String contentType = upstream.header("Content-Type");
            DlnaDebug.log("DLNA relay: HEAD answered from a 1-byte probe, upstream " + code
                    + " total=" + total + " " + contentType);
            if (code >= 400) {
                simple(out, code == 403 ? 403 : 502, "upstream refused the probe");
                return;
            }
            StringBuilder head = new StringBuilder();
            head.append("HTTP/1.1 200 OK\r\n");
            head.append("Content-Type: ").append(contentType != null ? contentType : mMimeType).append("\r\n");
            if (total != null) {
                head.append("Content-Length: ").append(total).append("\r\n");
            }
            head.append("Accept-Ranges: bytes\r\n");
            head.append(DLNA_HEADERS);
            head.append("Connection: close\r\n\r\n");
            try {
                out.write(head.toString().getBytes(StandardCharsets.ISO_8859_1));
                out.flush();
            } catch (IOException e) {
                DlnaDebug.trace("DLNA relay: TV closed after HEAD: " + e);
            }
        } finally {
            upstream.close(); // never read the 1-byte body: nothing to send for a HEAD
        }
    }

    private void relay(OutputStream out, String upstreamUrl, @Nullable String range) throws IOException {
        Request.Builder builder = new Request.Builder().url(upstreamUrl)
                .header("User-Agent", USER_AGENT)
                .header("Accept-Encoding", "identity");
        if (range != null) {
            builder.header("Range", range); // UNCHANGED - never mirrored into the query string
        }
        Response upstream;
        try {
            // Streaming client: bulk transfers legitimately outlive the shared client's callTimeout.
            upstream = OkHttpManager.instance().getStreamingClient().newCall(builder.build()).execute();
        } catch (IOException e) {
            Log.e(TAG, "upstream fetch failed: " + e);
            DlnaDebug.log("DLNA relay: upstream fetch FAILED: " + e);
            simple(out, 502, "upstream fetch failed");
            return;
        }
        try {
            int code = upstream.code();
            String contentType = upstream.header("Content-Type");
            String length = upstream.header("Content-Length");
            DlnaDebug.log("DLNA relay: upstream " + code + " " + contentType + " len=" + length);
            StringBuilder head = new StringBuilder();
            head.append("HTTP/1.1 ").append(code).append(' ').append(reason(code)).append("\r\n");
            head.append("Content-Type: ").append(contentType != null ? contentType : mMimeType).append("\r\n");
            if (length != null) {
                head.append("Content-Length: ").append(length).append("\r\n");
            }
            String contentRange = upstream.header("Content-Range");
            if (contentRange != null) {
                head.append("Content-Range: ").append(contentRange).append("\r\n");
            }
            head.append("Accept-Ranges: bytes\r\n");
            head.append(DLNA_HEADERS);
            boolean hasBody = upstream.body() != null && code != 204 && code != 304;
            boolean chunked = hasBody && length == null;
            if (chunked) {
                head.append("Transfer-Encoding: chunked\r\n");
            }
            head.append("Connection: close\r\n\r\n");
            try {
                out.write(head.toString().getBytes(StandardCharsets.ISO_8859_1));
                if (hasBody) {
                    long sent = copyBody(upstream.body().byteStream(), out, chunked);
                    DlnaDebug.trace("DLNA relay: body finished, " + sent + " bytes sent");
                }
                out.flush();
            } catch (IOException e) {
                Log.d(TAG, "renderer closed mid-stream (normal): " + e);
                DlnaDebug.trace("DLNA relay: TV closed the stream: " + e);
            }
        } finally {
            upstream.close();
        }
    }

    private static long copyBody(InputStream body, OutputStream out, boolean chunked) throws IOException {
        byte[] buffer = new byte[COPY_BUFFER_BYTES];
        long total = 0;
        int read;
        while ((read = body.read(buffer)) != -1) {
            total += read;
            if (chunked) {
                out.write(Integer.toHexString(read).getBytes(StandardCharsets.ISO_8859_1));
                out.write('\r');
                out.write('\n');
                out.write(buffer, 0, read);
                out.write('\r');
                out.write('\n');
            } else {
                out.write(buffer, 0, read);
            }
        }
        if (chunked) {
            out.write("0\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
        }
        return total;
    }

    // ---------------------------------------------------------------------------------
    // Minimal HTTP plumbing
    // ---------------------------------------------------------------------------------

    @Nullable
    private static String readLine(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder(96);
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') {
                int len = sb.length();
                if (len > 0 && sb.charAt(len - 1) == '\r') {
                    sb.setLength(len - 1);
                }
                return sb.toString();
            }
            sb.append((char) b);
            if (sb.length() > MAX_LINE_BYTES) {
                throw new IOException("request line too long");
            }
        }
        return sb.length() > 0 ? sb.toString() : null;
    }

    @Nullable
    private static Map<String, String> readHeaders(InputStream in) throws IOException {
        Map<String, String> headers = new HashMap<>();
        String line;
        while ((line = readLine(in)) != null) {
            if (line.isEmpty()) {
                return headers;
            }
            int colon = line.indexOf(':');
            if (colon <= 0) {
                return null;
            }
            headers.put(line.substring(0, colon).trim().toLowerCase(Locale.US), line.substring(colon + 1).trim());
        }
        return null;
    }

    private static void simple(OutputStream out, int code, String message) {
        try {
            byte[] body = message.getBytes(StandardCharsets.UTF_8);
            String head = "HTTP/1.1 " + code + ' ' + reason(code) + "\r\n"
                    + "Content-Type: text/plain; charset=utf-8\r\n"
                    + "Content-Length: " + body.length + "\r\n"
                    + "Connection: close\r\n\r\n";
            out.write(head.getBytes(StandardCharsets.ISO_8859_1));
            out.write(body);
            out.flush();
        } catch (IOException e) {
            // client gone
        }
    }

    private static String reason(int code) {
        switch (code) {
            case 200: return "OK";
            case 206: return "Partial Content";
            case 400: return "Bad Request";
            case 403: return "Forbidden";
            case 404: return "Not Found";
            case 405: return "Method Not Allowed";
            case 416: return "Range Not Satisfiable";
            case 502: return "Bad Gateway";
            default: return "Status";
        }
    }

    /** Host only: upstream URLs carry signed tokens that do not belong in logs. */
    private static String hostOf(String url) {
        try {
            String host = java.net.URI.create(url).getHost();
            return host != null ? host : "?";
        } catch (IllegalArgumentException e) {
            return "?";
        }
    }

    private static void closeQuietly(@Nullable Closeable closeable) {
        if (closeable != null) {
            try {
                closeable.close();
            } catch (IOException e) {
                // ignore
            }
        }
    }
}
