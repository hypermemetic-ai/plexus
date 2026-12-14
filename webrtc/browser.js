async function gather(peer, signal) {
  if (peer.iceGatheringState === "complete") return;
  await new Promise((resolve, reject) => {
    signal.throwIfAborted();
    peer.addEventListener("icegatheringstatechange", () => {
      if (peer.iceGatheringState === "complete") resolve();
    }, { signal });
    signal.addEventListener("abort", () => reject(signal.reason), { once: true });
  });
}

// The authenticated signaling stream stays live for the whole association.
export async function leasedAnswer(stream, ended, stopped) {
  const replies = stream[Symbol.asyncIterator]();
  ended.addEventListener("abort", () => void replies.return().catch(() => {}), { once: true });
  const first = await replies.next();
  if (first.done) throw Error("No WebRTC answer");
  void replies.next().then(
    () => stopped.abort(Error("Host closed the channel")),
    error => stopped.abort(error),
  );
  return first.value;
}

// Attach synchronously before negotiation to catch the first greeting.
export async function openDataChannel({ label, signal, rtc, exchange, attach, onVideo, videoBufferMs = 0, timeout = 30000 }) {
  signal.throwIfAborted();
  const peer = new RTCPeerConnection(rtc);
  const lifetime = new AbortController();
  const ended = lifetime.signal;
  const timer = setTimeout(() => close(Error("WebRTC timed out")), timeout);
  function close(reason) {
    if (ended.aborted) return;
    clearTimeout(timer);
    lifetime.abort(reason);
    peer.close();
  }
  const lost = () => close(Error("WebRTC connection lost"));
  signal.addEventListener("abort", () => close(signal.reason), { once: true, signal: ended });
  peer.addEventListener("connectionstatechange", () => {
    if (["disconnected", "failed", "closed"].includes(peer.connectionState)) lost();
  }, { signal: ended });
  try {
    if (onVideo) {
      peer.addEventListener("track", ({track, receiver}) => {
        if ("jitterBufferTarget" in receiver) receiver.jitterBufferTarget = videoBufferMs;
        if (videoBufferMs === 0 && "playoutDelayHint" in receiver) receiver.playoutDelayHint = 0;
        if (track.kind === "video") onVideo(track);
      }, { signal: ended });
      peer.addTransceiver("video", { direction: "recvonly" });
    }
    const channel = peer.createDataChannel(label, { ordered: true });
    channel.addEventListener("close", lost, { signal: ended });
    channel.addEventListener("error", lost, { signal: ended });
    const ready = attach(channel, ended, close);
    async function negotiate() {
      await peer.setLocalDescription(await peer.createOffer());
      await gather(peer, ended);
      ended.throwIfAborted();
      const sdp = await exchange(peer.localDescription.sdp, ended);
      ended.throwIfAborted();
      await peer.setRemoteDescription({ type: "answer", sdp });
    }
    const aborted = new Promise((_, reject) =>
      ended.addEventListener("abort", () => reject(ended.reason), { once: true }));
    await Promise.race([aborted, Promise.all([negotiate(), ready])]);
    ended.throwIfAborted();
    clearTimeout(timer);
    return { disconnect: () => close(), ended, stats: () => linkStats(peer) };
  } catch (error) {
    close(error);
    throw error;
  }
}

// Returns the browser Plexus runtime's Channel. Signaling must be a
// Connection authenticated to the intended peer, with rtc mounted on it.
export async function openPlexusChannel(signaling, { signal, rtc = {} } = {}) {
  const stopped = new AbortController();
  const part = 16383, max = 32 * 1024 * 1024;
  let dc, receive, closed;
  // A server may send its hello before the application installs Connection.
  const pending = [];
  let queued = 0;
  const live = await openDataChannel({
    label: "plexus/1", rtc,
    signal: signal ? AbortSignal.any([signal, stopped.signal]) : stopped.signal,
    exchange: (sdp, ended) => leasedAnswer(signaling.stream("rtc.open", { sdp }), ended, stopped),
    attach(channel, ended, close) {
      dc = channel;
      dc.binaryType = "arraybuffer";
      let parts = [], length = 0;
      dc.addEventListener("message", ({ data }) => {
        if (!(data instanceof ArrayBuffer)) return close(Error("Expected binary packet"));
        const bytes = new Uint8Array(data), last = bytes[0];
        length += bytes.length - 1;
        if (length > max || bytes.length > part + 1 ||
            !(last === 1 || (last === 0 && bytes.length === part + 1))) {
          return close(Error("Invalid Plexus fragment"));
        }
        parts.push(bytes.subarray(1));
        if (!last) return;
        if (!receive && (pending.length >= 16 || queued + length > max)) {
          return close(Error("WebRTC receive buffer limit exceeded"));
        }
        const frame = new Uint8Array(length);
        let offset = 0;
        for (const chunk of parts) { frame.set(chunk, offset); offset += chunk.length; }
        parts = [];
        length = 0;
        if (receive) receive(frame);
        else { pending.push(frame); queued += frame.length; }
      }, { signal: ended });
      ended.addEventListener("abort", () => closed?.(String(ended.reason)), { once: true });
      return new Promise(resolve => dc.addEventListener("open", resolve, { once: true, signal: ended }));
    },
  });
  return {
    ...live, binaryInput: true,
    receive(cb) {
      receive = cb;
      for (const frame of pending.splice(0)) {
        if (!live.ended.aborted) cb(frame);
      }
      queued = 0;
    },
    closed(cb) { if (live.ended.aborted) cb(String(live.ended.reason)); else closed = cb; },
    protocolError(reason) { stopped.abort(Error(reason)); },
    send(frame) {
      if (frame.length > max || dc.bufferedAmount + frame.length > 2 * max) {
        stopped.abort(Error("WebRTC buffer limit exceeded"));
        return;
      }
      try {
        let at = 0;
        do {
          const data = frame.subarray(at, at + part);
          const packet = new Uint8Array(1 + data.length);
          at += data.length;
          packet[0] = Number(at === frame.length);
          packet.set(data, 1);
          dc.send(packet);
        } while (at < frame.length);
      } catch (error) { stopped.abort(error); }
    },
  };
}

// Keep candidate addresses, certificates and identifiers out of diagnostics.
export async function linkStats(peer) {
  const stats = await peer.getStats();
  let pair;
  for (const row of stats.values()) {
    if (row.type === "transport" && row.selectedCandidatePairId) {
      pair = stats.get(row.selectedCandidatePairId);
      break;
    }
    if (row.type === "candidate-pair" && row.state === "succeeded" && row.nominated) pair = row;
  }
  const types = [pair?.localCandidateId, pair?.remoteCandidateId].map(id => stats.get(id)?.candidateType);
  const route = types.includes("relay") ? "TURN" : types.every(Boolean) ? "Direct" : null;
  const seconds = pair?.currentRoundTripTime;
  const result = { route, rttMs: Number.isFinite(seconds) ? Math.round(seconds * 1000) : null };
  for (const row of stats.values()) {
    if (row.type !== "inbound-rtp" || row.kind !== "video") continue;
    result.video = {
      bytes: row.bytesReceived, decoded: row.framesDecoded, dropped: row.framesDropped,
      width: row.frameWidth, height: row.frameHeight,
      lost: row.packetsLost, jitterMs: Math.round(row.jitter * 1000),
      decodeMs: row.framesDecoded ? Math.round(row.totalDecodeTime * 1000 / row.framesDecoded) : null,
    };
  }
  return result;
}
