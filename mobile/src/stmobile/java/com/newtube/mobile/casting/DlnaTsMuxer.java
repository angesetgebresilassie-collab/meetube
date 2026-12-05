package com.newtube.mobile.casting;

import androidx.annotation.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.Arrays;

import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;

/**
 * Streaming remuxer: one YouTube DASH H.264 video track plus one AAC audio track (each a fragmented
 * MP4 on googlevideo) in, ONE MPEG transport stream out. YouTube no longer offers a single muxed MP4,
 * and a DLNA renderer fetches exactly one URL, so the phone joins the two tracks itself. No
 * transcoding: the H.264 and AAC bytes are only re-wrapped (AVCC to Annex B, raw AAC to ADTS).
 *
 * <p>Both tracks are read with chunked {@code Range} requests, parsed fragment by fragment
 * ({@code moof}/{@code mdat}), and their samples are written interleaved by decode time. Timestamps
 * are rebased so the stream always starts at one second (no negative values, and the renderer's
 * clock reads from zero whatever the start point); the PCR runs 300 ms ahead of the video DTS.
 * PAT/PMT are repeated before every video keyframe. The output has no length and no index, so the
 * TV cannot seek it: a seek is the phone starting a NEW stream at the wanted position.</p>
 *
 * <p>Starting at a position: each track's {@code sidx} index (the box right after {@code moov} in a
 * YouTube DASH file) says where every fragment sits, so the muxer jumps straight to the fragment
 * that starts at or before the wanted time instead of downloading everything before it. A file
 * without a {@code sidx} falls back to reading from the start and dropping what comes before. The
 * stream begins at the first video keyframe at or after the fragment start; that real start time is
 * reported through {@link Callbacks#onStreamStart}.</p>
 *
 * <p>One instance serves one HTTP response; {@link #run} blocks until the stream ends, the TV closes
 * the connection (the {@link IOException} from the output), the stream is superseded
 * ({@link Callbacks#isCancelled}) or upstream fails.</p>
 */
final class DlnaTsMuxer {
    /** What the relay wants to know about one stream, and a way to stop a superseded one. */
    interface Callbacks {
        /** The first frame is about to be written; {@code mediaMs} is its position in the video. */
        void onStreamStart(long mediaMs);

        /** True once a newer stream replaced this one: stop downloading. */
        boolean isCancelled();
    }

    private static final int PID_PMT = 0x1000;
    private static final int PID_VIDEO = 0x100;
    private static final int PID_AUDIO = 0x101;
    /** Added to every timestamp (90 kHz ticks): one second, keeps PCR and DTS non-negative. */
    private static final long TS_OFFSET = 90_000L;
    /** The PCR leads the video DTS by this much (90 kHz ticks, 300 ms). */
    private static final long PCR_LEAD = 27_000L;
    private static final int MAX_BOX_BYTES = 256 * 1024 * 1024;

    private static final int MOOV = fourcc("moov");
    private static final int MOOF = fourcc("moof");
    private static final int MDAT = fourcc("mdat");
    private static final int SIDX = fourcc("sidx");
    private static final int TRAK = fourcc("trak");
    private static final int TKHD = fourcc("tkhd");
    private static final int MDIA = fourcc("mdia");
    private static final int MDHD = fourcc("mdhd");
    private static final int MINF = fourcc("minf");
    private static final int STBL = fourcc("stbl");
    private static final int STSD = fourcc("stsd");
    private static final int AVCC = fourcc("avcC");
    private static final int ESDS = fourcc("esds");
    private static final int MVEX = fourcc("mvex");
    private static final int TREX = fourcc("trex");
    private static final int TRAF = fourcc("traf");
    private static final int TFHD = fourcc("tfhd");
    private static final int TFDT = fourcc("tfdt");
    private static final int TRUN = fourcc("trun");

    private final OkHttpClient mClient;
    private final String mUserAgent;
    private final String mVideoUrl;
    private final String mAudioUrl;
    private final long mStartMs;
    @Nullable private final Callbacks mCallbacks;
    private final int[] mContinuity = new int[0x2000];
    /** DTS (90 kHz, TS_OFFSET included) of the first keyframe written: every timestamp is shifted by it. */
    private long mBase;

    DlnaTsMuxer(OkHttpClient client, String userAgent, String videoUrl, String audioUrl, long startMs) {
        this(client, userAgent, videoUrl, audioUrl, startMs, null);
    }

    DlnaTsMuxer(OkHttpClient client, String userAgent, String videoUrl, String audioUrl, long startMs,
            @Nullable Callbacks callbacks) {
        mClient = client;
        mUserAgent = userAgent;
        mVideoUrl = videoUrl;
        mAudioUrl = audioUrl;
        mStartMs = Math.max(startMs, 0);
        mCallbacks = callbacks;
    }

    // ---------------------------------------------------------------------------------
    // Public entry
    // ---------------------------------------------------------------------------------

    void run(OutputStream out) throws IOException {
        Track video = new Track(true, new RangedStream(mVideoUrl, mClient, mUserAgent));
        Track audio = new Track(false, new RangedStream(mAudioUrl, mClient, mUserAgent));
        readInit(video);
        readInit(audio);
        DlnaDebug.log("DLNA TS: tracks ready (video " + video.timescale + " Hz, audio " + audio.timescale
                + " Hz, index video=" + video.hasIndex() + " audio=" + audio.hasIndex() + ")");

        if (mStartMs > 0) {
            long target = mStartMs;
            if (video.hasIndex()) {
                target = seekTrack(video, mStartMs);
                DlnaDebug.log("DLNA TS: video jumps to the fragment at " + target + " ms (asked for " + mStartMs + ")");
            }
            if (audio.hasIndex()) {
                long audioStart = seekTrack(audio, target);
                DlnaDebug.log("DLNA TS: audio jumps to the fragment at " + audioStart + " ms");
            }
        }

        boolean started = false;
        long samples = 0;
        while (true) {
            if (mCallbacks != null && mCallbacks.isCancelled()) {
                throw new IOException("superseded by a newer stream");
            }
            fill(video);
            fill(audio);
            Sample v = video.queue.peek();
            Sample a = audio.queue.peek();
            if (v == null && a == null) {
                break;
            }
            Sample next;
            if (v == null) {
                next = audio.queue.poll();
            } else if (a == null || v.dts <= a.dts) {
                next = video.queue.poll();
            } else {
                next = audio.queue.poll();
            }
            if (next.video) {
                if (!started) {
                    if (!next.key) {
                        continue; // a TV can only start decoding on a keyframe
                    }
                    started = true;
                    mBase = next.dts;
                    long startMs = Math.max((mBase - TS_OFFSET) / 90, 0);
                    DlnaDebug.log("DLNA TS: stream begins at " + startMs + " ms (asked for " + mStartMs + ")");
                    if (mCallbacks != null) {
                        mCallbacks.onStreamStart(startMs);
                    }
                }
                if (next.key) {
                    writePsi(out, 0, patSection());
                    writePsi(out, PID_PMT, pmtSection());
                }
                writeVideo(out, video, next);
            } else if (started) {
                writeAudio(out, audio, next);
            }
            if (++samples == 1) {
                DlnaDebug.log("DLNA TS: first sample written");
            }
        }
        out.flush();
    }

    // ---------------------------------------------------------------------------------
    // Tracks
    // ---------------------------------------------------------------------------------

    private static final class Sample {
        final boolean video;
        final boolean key;
        final long dts;
        final long pts;
        final byte[] data;

        Sample(boolean video, boolean key, long dts, long pts, byte[] data) {
            this.video = video;
            this.key = key;
            this.dts = dts;
            this.pts = pts;
            this.data = data;
        }
    }

    private static final class Track {
        final boolean video;
        final RangedStream stream;
        final ArrayDeque<Sample> queue = new ArrayDeque<>();
        boolean eof;
        long timescale = 90_000;
        int trackId = 1;
        int trexDuration;
        int trexSize;
        int trexFlags;
        long nextDts;
        // index (sidx): where every fragment sits and when it starts
        @Nullable long[] refOffsets;
        @Nullable long[] refStartMs;
        /** The stream was moved to an indexed fragment: earlier ones were never read. */
        boolean seeked;
        // video
        int nalLengthSize = 4;
        byte[] annexBParams = new byte[0];
        // audio
        int aot = 2;
        int freqIndex = 4;
        int channels = 2;

        Track(boolean video, RangedStream stream) {
            this.video = video;
            this.stream = stream;
        }

        boolean hasIndex() {
            return refOffsets != null && refStartMs != null && refOffsets.length > 0;
        }
    }

    private void readInit(Track t) throws IOException {
        while (true) {
            Box box = readBox(t.stream);
            if (box == null) {
                throw new IOException("no moov box in the " + (t.video ? "video" : "audio") + " stream");
            }
            if (box.type == MOOV) {
                parseMoov(t, box.data);
                readIndex(t);
                return;
            }
        }
    }

    /**
     * Looks for the {@code sidx} right after {@code moov}. Leaves the stream at the first fragment
     * either way; a file without an index just cannot be jumped into.
     */
    private static void readIndex(Track t) {
        long resume = t.stream.logicalPosition();
        try {
            for (int i = 0; i < 4; i++) {
                long boxStart = t.stream.logicalPosition();
                Box box = readBox(t.stream);
                if (box == null || box.type == MOOF || box.type == MDAT) {
                    break; // the fragments begin: no index in front of them
                }
                resume = t.stream.logicalPosition();
                if (box.type == SIDX) {
                    parseSidx(t, box.data, boxStart + box.data.length);
                    break;
                }
            }
        } catch (IOException e) {
            DlnaDebug.trace("DLNA TS: no usable index (" + e.getMessage() + "), will read from the start");
        }
        if (t.stream.logicalPosition() != resume) {
            t.stream.seek(resume);
        }
    }

    /** {@code anchor} is the byte right after the sidx box: the first subsegment starts first_offset past it. */
    private static void parseSidx(Track t, byte[] d, long anchor) {
        int p = contentStart(d);
        if (p + 24 > d.length) {
            return;
        }
        int version = d[p] & 0xFF;
        p += 4; // version + flags
        p += 4; // reference_ID
        long timescale = u32(d, p);
        p += 4;
        long earliest;
        long firstOffset;
        if (version == 0) {
            earliest = u32(d, p);
            firstOffset = u32(d, p + 4);
            p += 8;
        } else {
            if (p + 16 + 4 > d.length) {
                return;
            }
            earliest = u64(d, p);
            firstOffset = u64(d, p + 8);
            p += 16;
        }
        p += 2; // reserved
        int count = u16(d, p);
        p += 2;
        if (timescale <= 0 || count <= 0 || p + (long) count * 12 > d.length) {
            return;
        }
        long[] offsets = new long[count];
        long[] starts = new long[count];
        long offset = anchor + firstOffset;
        long time = earliest;
        for (int i = 0; i < count; i++) {
            long word = u32(d, p);
            long duration = u32(d, p + 4);
            p += 12;
            if (((word >>> 31) & 1) != 0) {
                return; // a sidx that points at other sidx boxes: not handled, read from the start
            }
            offsets[i] = offset;
            starts[i] = time * 1000L / timescale;
            offset += word & 0x7FFFFFFFL;
            time += duration;
        }
        t.refOffsets = offsets;
        t.refStartMs = starts;
        DlnaDebug.trace("DLNA TS: " + (t.video ? "video" : "audio") + " index has " + count + " fragments");
    }

    /** Moves {@code t} to the indexed fragment that starts at or before {@code ms}; returns that start (ms). */
    private static long seekTrack(Track t, long ms) {
        long[] starts = t.refStartMs;
        long[] offsets = t.refOffsets;
        int index = 0;
        for (int i = 0; i < starts.length; i++) {
            if (starts[i] <= ms) {
                index = i;
            } else {
                break;
            }
        }
        t.stream.seek(offsets[index]);
        t.seeked = true;
        return starts[index];
    }

    private static void parseMoov(Track t, byte[] moov) throws IOException {
        int cs = contentStart(moov);
        int[] trak = child(moov, cs, moov.length, TRAK);
        if (trak == null) {
            throw new IOException("moov has no trak");
        }
        int[] tkhd = child(moov, trak[0], trak[1], TKHD);
        if (tkhd != null) {
            int version = moov[tkhd[0]] & 0xFF;
            t.trackId = (int) u32(moov, tkhd[0] + (version == 1 ? 20 : 12));
        }
        int[] mdia = child(moov, trak[0], trak[1], MDIA);
        if (mdia == null) {
            throw new IOException("trak has no mdia");
        }
        int[] mdhd = child(moov, mdia[0], mdia[1], MDHD);
        if (mdhd != null) {
            int version = moov[mdhd[0]] & 0xFF;
            long scale = u32(moov, mdhd[0] + (version == 1 ? 20 : 12));
            if (scale > 0) {
                t.timescale = scale;
            }
        }
        int[] minf = child(moov, mdia[0], mdia[1], MINF);
        int[] stbl = minf == null ? null : child(moov, minf[0], minf[1], STBL);
        int[] stsd = stbl == null ? null : child(moov, stbl[0], stbl[1], STSD);
        if (stsd == null) {
            throw new IOException("track has no stsd");
        }
        int entry = stsd[0] + 8; // fullbox (4) + entry_count (4)
        int entryEnd = (int) Math.min(entry + u32(moov, entry), moov.length);
        if (t.video) {
            int[] avcc = child(moov, entry + 8 + 78, entryEnd, AVCC);
            if (avcc == null) {
                throw new IOException("video track is not H.264 (no avcC)");
            }
            parseAvcc(t, moov, avcc[0]);
        } else {
            int[] esds = child(moov, entry + 8 + 28, entryEnd, ESDS);
            if (esds == null) {
                throw new IOException("audio track is not AAC (no esds)");
            }
            parseDescriptors(t, moov, esds[0] + 4, esds[1]);
        }
        int[] mvex = child(moov, cs, moov.length, MVEX);
        int[] trex = mvex == null ? null : child(moov, mvex[0], mvex[1], TREX);
        if (trex != null) {
            t.trexDuration = (int) u32(moov, trex[0] + 12);
            t.trexSize = (int) u32(moov, trex[0] + 16);
            t.trexFlags = (int) u32(moov, trex[0] + 20);
        }
    }

    private static void parseAvcc(Track t, byte[] d, int p) {
        t.nalLengthSize = (d[p + 4] & 3) + 1;
        ByteArrayOutputStream params = new ByteArrayOutputStream();
        int q = p + 6;
        int sps = d[p + 5] & 0x1F;
        for (int i = 0; i < sps; i++) {
            int len = u16(d, q);
            appendNal(params, d, q + 2, len);
            q += 2 + len;
        }
        int pps = d[q++] & 0xFF;
        for (int i = 0; i < pps; i++) {
            int len = u16(d, q);
            appendNal(params, d, q + 2, len);
            q += 2 + len;
        }
        t.annexBParams = params.toByteArray();
    }

    private static void appendNal(ByteArrayOutputStream out, byte[] d, int off, int len) {
        out.write(0);
        out.write(0);
        out.write(0);
        out.write(1);
        out.write(d, off, len);
    }

    /** Walk ES_Descriptor / DecoderConfigDescriptor to the AudioSpecificConfig. */
    private static void parseDescriptors(Track t, byte[] d, int p, int end) {
        while (p + 2 <= end) {
            int tag = d[p++] & 0xFF;
            int len = 0;
            int b;
            int count = 0;
            do {
                b = d[p++] & 0xFF;
                len = (len << 7) | (b & 0x7F);
                count++;
            } while ((b & 0x80) != 0 && count < 4 && p < end);
            int bodyEnd = Math.min(p + len, end);
            if (tag == 0x03) { // ES_Descriptor: ES_ID(2) flags(1) [...]
                int q = p + 2;
                int flags = d[q++] & 0xFF;
                if ((flags & 0x80) != 0) q += 2;
                if ((flags & 0x40) != 0) q += (d[q] & 0xFF) + 1;
                if ((flags & 0x20) != 0) q += 2;
                parseDescriptors(t, d, q, bodyEnd);
            } else if (tag == 0x04) { // DecoderConfigDescriptor: 13 fixed bytes
                parseDescriptors(t, d, p + 13, bodyEnd);
            } else if (tag == 0x05 && bodyEnd - p >= 2) { // DecoderSpecificInfo = AudioSpecificConfig
                int b0 = d[p] & 0xFF;
                int b1 = d[p + 1] & 0xFF;
                t.aot = b0 >> 3;
                t.freqIndex = ((b0 & 7) << 1) | (b1 >> 7);
                t.channels = (b1 >> 3) & 0xF;
            }
            p = bodyEnd;
        }
    }

    private void fill(Track t) throws IOException {
        while (t.queue.isEmpty() && !t.eof) {
            readFragment(t);
        }
    }

    private void readFragment(Track t) throws IOException {
        Box moof = null;
        while (true) {
            Box box = readBox(t.stream);
            if (box == null) {
                t.eof = true;
                return;
            }
            if (box.type == MOOF) {
                moof = box;
            } else if (box.type == MDAT && moof != null) {
                buildSamples(t, moof, box);
                return;
            }
            // sidx, styp, free, ...: skipped
        }
    }

    private void buildSamples(Track t, Box moofBox, Box mdatBox) {
        byte[] moof = moofBox.data;
        byte[] mdat = mdatBox.data;
        int cs = contentStart(moof);
        int[] traf = child(moof, cs, moof.length, TRAF);
        if (traf == null) {
            return;
        }
        int defaultDuration = t.trexDuration;
        int defaultSize = t.trexSize;
        int defaultFlags = t.trexFlags;
        int[] tfhd = child(moof, traf[0], traf[1], TFHD);
        if (tfhd != null) {
            int p = tfhd[0];
            int flags = (int) (u32(moof, p) & 0xFFFFFF);
            p += 8; // flags + track id
            if ((flags & 0x1) != 0) p += 8;
            if ((flags & 0x2) != 0) p += 4;
            if ((flags & 0x8) != 0) { defaultDuration = (int) u32(moof, p); p += 4; }
            if ((flags & 0x10) != 0) { defaultSize = (int) u32(moof, p); p += 4; }
            if ((flags & 0x20) != 0) { defaultFlags = (int) u32(moof, p); }
        }
        int[] tfdt = child(moof, traf[0], traf[1], TFDT);
        if (tfdt != null) {
            int version = moof[tfdt[0]] & 0xFF;
            t.nextDts = version == 1 ? u64(moof, tfdt[0] + 4) : u32(moof, tfdt[0] + 4);
        }

        java.util.ArrayList<Sample> built = new java.util.ArrayList<>();
        int mdatContent = contentStart(mdat);
        int running = 0; // sample bytes consumed so far when a trun has no data_offset
        int p = traf[0];
        while (p + 8 <= traf[1]) {
            long size = u32(moof, p);
            int type = (int) u32(moof, p + 4);
            if (size < 8 || p + size > traf[1]) {
                break;
            }
            if (type == TRUN) {
                int q = p + 8;
                int flags = (int) (u32(moof, q) & 0xFFFFFF);
                int count = (int) u32(moof, q + 4);
                q += 8;
                int dataOffset = Integer.MIN_VALUE;
                if ((flags & 0x1) != 0) { dataOffset = (int) u32(moof, q); q += 4; }
                int firstFlags = 0;
                boolean hasFirstFlags = (flags & 0x4) != 0;
                if (hasFirstFlags) { firstFlags = (int) u32(moof, q); q += 4; }
                // data_offset is relative to the moof start; the mdat box follows the moof directly.
                int pos = dataOffset != Integer.MIN_VALUE
                        ? dataOffset - moof.length : mdatContent + running;
                for (int i = 0; i < count; i++) {
                    int duration = defaultDuration;
                    int sampleSize = defaultSize;
                    int sampleFlags = defaultFlags;
                    int cto = 0;
                    if ((flags & 0x100) != 0) { duration = (int) u32(moof, q); q += 4; }
                    if ((flags & 0x200) != 0) { sampleSize = (int) u32(moof, q); q += 4; }
                    if ((flags & 0x400) != 0) { sampleFlags = (int) u32(moof, q); q += 4; }
                    if ((flags & 0x800) != 0) { cto = (int) u32(moof, q); q += 4; }
                    if (i == 0 && hasFirstFlags) {
                        sampleFlags = firstFlags;
                    }
                    if (sampleSize < 0 || pos < 0 || pos + sampleSize > mdat.length) {
                        break;
                    }
                    boolean key = !t.video || (sampleFlags & 0x10000) == 0;
                    long dts = t.nextDts * 90_000L / t.timescale + TS_OFFSET;
                    long pts = (t.nextDts + cto) * 90_000L / t.timescale + TS_OFFSET;
                    built.add(new Sample(t.video, key, dts, pts, Arrays.copyOfRange(mdat, pos, pos + sampleSize)));
                    pos += sampleSize;
                    running += sampleSize;
                    t.nextDts += duration;
                }
            }
            p += (int) size;
        }
        if (built.isEmpty()) {
            return;
        }
        // Without an index to jump with: drop whole fragments that end before the requested start
        // (they start on a keyframe). A track that jumped through its index never read them.
        long endMs = (built.get(built.size() - 1).dts - TS_OFFSET) / 90;
        if (mStartMs > 0 && !t.seeked && endMs < mStartMs) {
            return;
        }
        t.queue.addAll(built);
    }

    // ---------------------------------------------------------------------------------
    // Transport stream output
    // ---------------------------------------------------------------------------------

    private void writeVideo(OutputStream out, Track t, Sample s) throws IOException {
        ByteArrayOutputStream es = new ByteArrayOutputStream(s.data.length + t.annexBParams.length + 16);
        es.write(new byte[]{0, 0, 0, 1, 0x09, (byte) 0xF0}, 0, 6); // access unit delimiter
        if (s.key) {
            es.write(t.annexBParams, 0, t.annexBParams.length);
        }
        int n = t.nalLengthSize;
        int p = 0;
        while (p + n <= s.data.length) {
            int len = 0;
            for (int i = 0; i < n; i++) {
                len = (len << 8) | (s.data[p + i] & 0xFF);
            }
            p += n;
            if (len <= 0 || p + len > s.data.length) {
                break;
            }
            es.write(0);
            es.write(0);
            es.write(0);
            es.write(1);
            es.write(s.data, p, len);
            p += len;
        }
        long pts = s.pts - mBase + TS_OFFSET;
        long dts = s.dts - mBase + TS_OFFSET;
        byte[] pes = pes(0xE0, es.toByteArray(), pts, dts, true);
        packetize(out, PID_VIDEO, pes, Math.max(dts - PCR_LEAD, 0));
    }

    private void writeAudio(OutputStream out, Track t, Sample s) throws IOException {
        if (s.pts < mBase) {
            return; // before the first video frame: the TV has nothing to pair it with
        }
        int frameLength = s.data.length + 7;
        byte[] adts = new byte[frameLength];
        adts[0] = (byte) 0xFF;
        adts[1] = (byte) 0xF1;
        adts[2] = (byte) (((t.aot - 1) << 6) | (t.freqIndex << 2) | (t.channels >> 2));
        adts[3] = (byte) (((t.channels & 3) << 6) | (frameLength >> 11));
        adts[4] = (byte) ((frameLength >> 3) & 0xFF);
        adts[5] = (byte) (((frameLength & 7) << 5) | 0x1F);
        adts[6] = (byte) 0xFC;
        System.arraycopy(s.data, 0, adts, 7, s.data.length);
        byte[] pes = pes(0xC0, adts, s.pts - mBase + TS_OFFSET, -1, false);
        packetize(out, PID_AUDIO, pes, -1);
    }

    private static byte[] pes(int streamId, byte[] payload, long pts, long dts, boolean video) {
        boolean hasDts = dts >= 0;
        int headerData = hasDts ? 10 : 5;
        int pesLength = video ? 0 : 3 + headerData + payload.length;
        if (pesLength > 0xFFFF) {
            pesLength = 0;
        }
        byte[] out = new byte[9 + headerData + payload.length];
        out[0] = 0;
        out[1] = 0;
        out[2] = 1;
        out[3] = (byte) streamId;
        out[4] = (byte) (pesLength >> 8);
        out[5] = (byte) pesLength;
        out[6] = (byte) 0x80;
        out[7] = (byte) (hasDts ? 0xC0 : 0x80);
        out[8] = (byte) headerData;
        int p = 9;
        p = putTimestamp(out, p, hasDts ? 3 : 2, pts);
        if (hasDts) {
            p = putTimestamp(out, p, 1, dts);
        }
        System.arraycopy(payload, 0, out, p, payload.length);
        return out;
    }

    private static int putTimestamp(byte[] out, int p, int prefix, long ts) {
        out[p] = (byte) ((prefix << 4) | (((ts >> 30) & 0x07) << 1) | 1);
        out[p + 1] = (byte) ((ts >> 22) & 0xFF);
        out[p + 2] = (byte) ((((ts >> 15) & 0x7F) << 1) | 1);
        out[p + 3] = (byte) ((ts >> 7) & 0xFF);
        out[p + 4] = (byte) (((ts & 0x7F) << 1) | 1);
        return p + 5;
    }

    /** Split one PES packet into 188-byte TS packets; {@code pcr} >= 0 puts a PCR in the first one. */
    private void packetize(OutputStream out, int pid, byte[] pes, long pcr) throws IOException {
        int offset = 0;
        boolean first = true;
        while (offset < pes.length) {
            boolean withPcr = first && pcr >= 0;
            int n = Math.min(pes.length - offset, withPcr ? 176 : 184);
            int adaptation = 184 - n;
            byte[] packet = new byte[188];
            packet[0] = 0x47;
            packet[1] = (byte) ((first ? 0x40 : 0) | (pid >> 8));
            packet[2] = (byte) pid;
            packet[3] = (byte) ((adaptation > 0 ? 0x30 : 0x10) | (mContinuity[pid]++ & 0x0F));
            int p = 4;
            if (adaptation > 0) {
                packet[p++] = (byte) (adaptation - 1);
                if (adaptation > 1) {
                    packet[p++] = (byte) (withPcr ? 0x10 : 0x00);
                    if (withPcr) {
                        packet[p++] = (byte) ((pcr >> 25) & 0xFF);
                        packet[p++] = (byte) ((pcr >> 17) & 0xFF);
                        packet[p++] = (byte) ((pcr >> 9) & 0xFF);
                        packet[p++] = (byte) ((pcr >> 1) & 0xFF);
                        packet[p++] = (byte) (((pcr & 1) << 7) | 0x7E);
                        packet[p++] = 0;
                    }
                    while (p < 4 + adaptation) {
                        packet[p++] = (byte) 0xFF;
                    }
                }
            }
            System.arraycopy(pes, offset, packet, p, n);
            out.write(packet);
            offset += n;
            first = false;
        }
    }

    private static byte[] patSection() {
        byte[] s = new byte[16];
        s[0] = 0x00; // table id
        s[1] = (byte) 0xB0;
        s[2] = 0x0D; // section length
        s[3] = 0x00;
        s[4] = 0x01; // transport stream id
        s[5] = (byte) 0xC1;
        s[6] = 0x00;
        s[7] = 0x00;
        s[8] = 0x00;
        s[9] = 0x01; // program number 1
        s[10] = (byte) (0xE0 | (PID_PMT >> 8));
        s[11] = (byte) PID_PMT;
        int crc = crc32(s, 0, 12);
        putInt(s, 12, crc);
        return s;
    }

    private static byte[] pmtSection() {
        byte[] s = new byte[27];
        s[0] = 0x02; // table id
        s[1] = (byte) 0xB0;
        s[2] = 0x17; // section length
        s[3] = 0x00;
        s[4] = 0x01; // program number 1
        s[5] = (byte) 0xC1;
        s[6] = 0x00;
        s[7] = 0x00;
        s[8] = (byte) (0xE0 | (PID_VIDEO >> 8)); // PCR PID = video
        s[9] = (byte) PID_VIDEO;
        s[10] = (byte) 0xF0;
        s[11] = 0x00; // program info length 0
        s[12] = 0x1B; // H.264
        s[13] = (byte) (0xE0 | (PID_VIDEO >> 8));
        s[14] = (byte) PID_VIDEO;
        s[15] = (byte) 0xF0;
        s[16] = 0x00;
        s[17] = 0x0F; // AAC (ADTS)
        s[18] = (byte) (0xE0 | (PID_AUDIO >> 8));
        s[19] = (byte) PID_AUDIO;
        s[20] = (byte) 0xF0;
        s[21] = 0x00;
        int crc = crc32(s, 0, 23);
        putInt(s, 23, crc);
        return s;
    }

    private void writePsi(OutputStream out, int pid, byte[] section) throws IOException {
        byte[] packet = new byte[188];
        Arrays.fill(packet, (byte) 0xFF);
        packet[0] = 0x47;
        packet[1] = (byte) (0x40 | (pid >> 8));
        packet[2] = (byte) pid;
        packet[3] = (byte) (0x10 | (mContinuity[pid]++ & 0x0F));
        packet[4] = 0; // pointer field
        System.arraycopy(section, 0, packet, 5, section.length);
        out.write(packet);
    }

    /** MPEG-2 CRC-32 (poly 0x04C11DB7, init all ones, no reflection, no final xor). */
    private static int crc32(byte[] d, int off, int len) {
        int crc = 0xFFFFFFFF;
        for (int i = off; i < off + len; i++) {
            crc ^= (d[i] & 0xFF) << 24;
            for (int b = 0; b < 8; b++) {
                crc = (crc & 0x80000000) != 0 ? (crc << 1) ^ 0x04C11DB7 : crc << 1;
            }
        }
        return crc;
    }

    private static void putInt(byte[] d, int off, int v) {
        d[off] = (byte) (v >>> 24);
        d[off + 1] = (byte) (v >>> 16);
        d[off + 2] = (byte) (v >>> 8);
        d[off + 3] = (byte) v;
    }

    // ---------------------------------------------------------------------------------
    // MP4 box plumbing
    // ---------------------------------------------------------------------------------

    private static final class Box {
        final int type;
        final byte[] data; // the whole box, header included

        Box(int type, byte[] data) {
            this.type = type;
            this.data = data;
        }
    }

    @Nullable
    private static Box readBox(InputStream in) throws IOException {
        byte[] header = new byte[8];
        if (!readFully(in, header, 0, 8)) {
            return null;
        }
        long size = u32(header, 0);
        int type = (int) u32(header, 4);
        byte[] large = null;
        int headerLength = 8;
        if (size == 1) {
            large = new byte[8];
            if (!readFully(in, large, 0, 8)) {
                throw new IOException("truncated box header");
            }
            size = u64(large, 0);
            headerLength = 16;
        } else if (size == 0) {
            throw new IOException("box without a size");
        }
        if (size < headerLength || size > MAX_BOX_BYTES) {
            throw new IOException("implausible box size " + size);
        }
        byte[] data = new byte[(int) size];
        System.arraycopy(header, 0, data, 0, 8);
        if (large != null) {
            System.arraycopy(large, 0, data, 8, 8);
        }
        if (size > headerLength && !readFully(in, data, headerLength, (int) size - headerLength)) {
            throw new IOException("truncated box");
        }
        return new Box(type, data);
    }

    /** False on a clean end of stream before the first byte; IOException on a partial read. */
    private static boolean readFully(InputStream in, byte[] b, int off, int len) throws IOException {
        int total = 0;
        while (total < len) {
            int n = in.read(b, off + total, len - total);
            if (n < 0) {
                if (total == 0) {
                    return false;
                }
                throw new IOException("unexpected end of stream");
            }
            total += n;
        }
        return true;
    }

    /** First child box of type {@code type} between from and to: {contentStart, end, boxStart}, or null. */
    @Nullable
    private static int[] child(byte[] d, int from, int to, int type) {
        int p = from;
        while (p + 8 <= to) {
            long size = u32(d, p);
            int t = (int) u32(d, p + 4);
            int headerLength = 8;
            if (size == 1) {
                size = u64(d, p + 8);
                headerLength = 16;
            } else if (size == 0) {
                size = to - p;
            }
            if (size < headerLength || p + size > to) {
                return null;
            }
            if (t == type) {
                return new int[]{p + headerLength, (int) (p + size), p};
            }
            p += (int) size;
        }
        return null;
    }

    private static int contentStart(byte[] box) {
        return u32(box, 0) == 1 ? 16 : 8;
    }

    private static int fourcc(String s) {
        return (s.charAt(0) << 24) | (s.charAt(1) << 16) | (s.charAt(2) << 8) | s.charAt(3);
    }

    private static long u32(byte[] d, int p) {
        return ((long) (d[p] & 0xFF) << 24) | ((d[p + 1] & 0xFF) << 16) | ((d[p + 2] & 0xFF) << 8) | (d[p + 3] & 0xFF);
    }

    private static long u64(byte[] d, int p) {
        return (u32(d, p) << 32) | u32(d, p + 4);
    }

    private static int u16(byte[] d, int p) {
        return ((d[p] & 0xFF) << 8) | (d[p + 1] & 0xFF);
    }

    // ---------------------------------------------------------------------------------
    // Upstream reader
    // ---------------------------------------------------------------------------------

    /** Sequential read of a googlevideo file through chunked Range requests (no throttled full GET). */
    private static final class RangedStream extends InputStream {
        private static final long FIRST_CHUNK = 1_048_576L;
        private static final long CHUNK = 2_097_152L;

        private final String mUrl;
        private final OkHttpClient mClient;
        private final String mUserAgent;
        private long mPosition;
        private long mTotal = -1;
        private byte[] mBuffer = new byte[0];
        private int mBufferPosition;
        private boolean mEnd;

        RangedStream(String url, OkHttpClient client, String userAgent) {
            mUrl = url;
            mClient = client;
            mUserAgent = userAgent;
        }

        /** Byte offset of the next byte {@link #read} would return. */
        long logicalPosition() {
            return mPosition - (mBuffer.length - mBufferPosition);
        }

        /** Continue reading from {@code position}: inside the current buffer it is free, otherwise a new Range. */
        void seek(long position) {
            long bufferStart = mPosition - mBuffer.length;
            if (position >= bufferStart && position <= mPosition) {
                mBufferPosition = (int) (position - bufferStart);
                mEnd = false;
                return;
            }
            mPosition = Math.max(position, 0);
            mBuffer = new byte[0];
            mBufferPosition = 0;
            mEnd = false;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            int n = read(one, 0, 1);
            return n < 0 ? -1 : (one[0] & 0xFF);
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return 0;
            }
            while (mBufferPosition >= mBuffer.length) {
                if (mEnd) {
                    return -1;
                }
                fetch();
            }
            int n = Math.min(len, mBuffer.length - mBufferPosition);
            System.arraycopy(mBuffer, mBufferPosition, b, off, n);
            mBufferPosition += n;
            return n;
        }

        private void fetch() throws IOException {
            if (mTotal >= 0 && mPosition >= mTotal) {
                mEnd = true;
                return;
            }
            long chunk = mPosition == 0 ? FIRST_CHUNK : CHUNK;
            long end = mPosition + chunk - 1;
            if (mTotal >= 0) {
                end = Math.min(end, mTotal - 1);
            }
            Request request = new Request.Builder().url(mUrl)
                    .header("User-Agent", mUserAgent)
                    .header("Accept-Encoding", "identity")
                    .header("Range", "bytes=" + mPosition + "-" + end)
                    .build();
            try (Response response = mClient.newCall(request).execute()) {
                int code = response.code();
                if (code == 416) {
                    mEnd = true;
                    mBuffer = new byte[0];
                    mBufferPosition = 0;
                    return;
                }
                if (code != 206 && !(code == 200 && mPosition == 0)) {
                    throw new IOException("upstream HTTP " + code);
                }
                byte[] body = response.body() != null ? response.body().bytes() : new byte[0];
                String contentRange = response.header("Content-Range");
                if (contentRange != null) {
                    int slash = contentRange.lastIndexOf('/');
                    if (slash >= 0) {
                        try {
                            mTotal = Long.parseLong(contentRange.substring(slash + 1).trim());
                        } catch (NumberFormatException e) {
                            // total unknown: the next request ends with a 416 or an empty body
                        }
                    }
                }
                mBuffer = body;
                mBufferPosition = 0;
                mPosition += body.length;
                if (code == 200) {
                    mTotal = mPosition; // the whole file came back: nothing more to ask for
                }
                if (body.length == 0) {
                    mEnd = true;
                }
            }
        }
    }
}
