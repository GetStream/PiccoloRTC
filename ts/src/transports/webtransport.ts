import { PiccoloError } from "../errors.ts";
import { parseConnectorTarget } from "../policy.ts";
import {
  FLOW_EPHEMERAL,
  FLOW_RTCP,
  FLOW_RTP,
  FLOW_STATS,
  MAX_INCOMING_UNI_STREAMS,
  MAX_PENDING_MEDIA_WRITES,
  MAX_TUNNEL_MEDIA_FRAME,
  MAX_UNI_STREAM_MESSAGE_BYTES,
  TransportKind,
  WS_PATH,
  type Connector,
  type TransportLink,
} from "../types.ts";
import { decodeFlow, encodeFlow, encodeVarintFrame, VarintFrameReader } from "../wire.ts";

export interface WebTransportCertificateHash {
  algorithm: "sha-256";
  value: BufferSource;
}

export interface WebTransportOptions {
  serverCertificateHashes?: WebTransportCertificateHash[];
}

export interface WebTransportBidirectionalStreamLike {
  readable: ReadableStream<Uint8Array>;
  writable: WritableStream<Uint8Array>;
}

export interface WebTransportDatagramsLike {
  readable: ReadableStream<Uint8Array>;
  writable: WritableStream<Uint8Array>;
  maxDatagramSize?: number;
}

export interface WebTransportLike {
  readonly ready: Promise<void>;
  readonly closed: Promise<unknown>;
  readonly datagrams: WebTransportDatagramsLike;
  readonly incomingUnidirectionalStreams: ReadableStream<ReadableStream<Uint8Array>>;
  createBidirectionalStream(): Promise<WebTransportBidirectionalStreamLike>;
  createUnidirectionalStream(): Promise<WritableStream<Uint8Array>>;
  close(closeInfo?: { closeCode?: number; reason?: string }): void;
}

export type WebTransportConstructor = new (
  url: string,
  options?: WebTransportOptions,
) => WebTransportLike;

export interface WebTransportConnectorOptions {
  wsPath?: string;
  dialTimeoutMs?: number;
  WebTransport?: WebTransportConstructor;
  serverCertificateHashes?: WebTransportCertificateHash[];
  transformUrl?: (httpsUrl: string) => string;
}

const DEFAULT_QUIC_DIAL_TIMEOUT_MS = 2_500;
const MAX_PENDING_SIGNAL_BYTES = 512 * 1024;
const MAX_PENDING_SIGNAL_FRAMES = 64;
const SIGNAL_FEED_CHUNK_BYTES = 8 * 1024;
const UNI_STREAM_TIMEOUT_MS = 10_000;

function withTimeout<T>(promise: Promise<T>, ms: number, msg: string, onTimeout?: () => void): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => {
      onTimeout?.();
      reject(new PiccoloError("timeout", msg));
    }, ms);
    promise.then(
      (v) => {
        clearTimeout(timer);
        resolve(v);
      },
      (e) => {
        clearTimeout(timer);
        reject(e);
      },
    );
  });
}

class WebTransportLink implements TransportLink {
  readonly transport = TransportKind.Quic;
  readonly mediaCapable = true;
  readonly usesDatagrams = true;

  get maxDatagramSize(): number {
    const rawMax = this.wt.datagrams.maxDatagramSize;
    if (typeof rawMax !== "number" || !Number.isFinite(rawMax) || rawMax <= 1) {
      return 0;
    }
    return Math.min(MAX_TUNNEL_MEDIA_FRAME, Math.floor(rawMax));
  }

  private _onFrame: ((frame: Uint8Array) => void) | undefined;
  private _onUniFrame: ((frame: Uint8Array) => void) | undefined;
  onRTP: ((packet: Uint8Array) => void) | undefined;
  onRTCP: ((packet: Uint8Array) => void) | undefined;
  onStats: ((frame: Uint8Array) => void) | undefined;
  onEphemeral: ((frame: Uint8Array) => void) | undefined;
  private _onClose: ((error?: Error) => void) | undefined;

  private readonly wt: WebTransportLike;
  private readonly sigReader: ReadableStreamDefaultReader<Uint8Array>;
  private readonly sigWriter: WritableStreamDefaultWriter<Uint8Array>;
  private readonly dgReader: ReadableStreamDefaultReader<Uint8Array>;
  private readonly dgWriter: WritableStreamDefaultWriter<Uint8Array>;
  private readonly uniStreamReader: ReadableStreamDefaultReader<ReadableStream<Uint8Array>>;
  private readonly frameReader = new VarintFrameReader();

  private readonly pendingFrames: Uint8Array[] = [];
  private readonly pendingUniFrames: Uint8Array[] = [];
  private pendingClose: { err: Error | undefined } | undefined;

  private readonly sigQueue: Array<{
    frame: Uint8Array;
    resolve: () => void;
    reject: (err: Error) => void;
  }> = [];
  private sigQueueBytes = 0;
  private sigFlushing = false;
  private activeSigReject: ((err: Error) => void) | undefined;

  private readonly ctrlDgQueue: Uint8Array[] = [];
  private readonly rtpDgQueue: Uint8Array[] = [];
  private dgFlushing = false;
  private activeUniReads = 0;
  private activeUniWrites = 0;
  private closed = false;

  get onFrame(): ((frame: Uint8Array) => void) | undefined {
    return this._onFrame;
  }
  set onFrame(cb: ((frame: Uint8Array) => void) | undefined) {
    this._onFrame = cb;
    if (cb && this.pendingFrames.length > 0) {
      for (const f of this.pendingFrames.splice(0)) cb(f);
    }
  }

  get onUniFrame(): ((frame: Uint8Array) => void) | undefined {
    return this._onUniFrame;
  }
  set onUniFrame(cb: ((frame: Uint8Array) => void) | undefined) {
    this._onUniFrame = cb;
    if (cb && this.pendingUniFrames.length > 0) {
      for (const f of this.pendingUniFrames.splice(0)) cb(f);
    }
  }

  get onClose(): ((error?: Error) => void) | undefined {
    return this._onClose;
  }
  set onClose(cb: ((error?: Error) => void) | undefined) {
    this._onClose = cb;
    if (cb && this.pendingClose) {
      const pc = this.pendingClose;
      this.pendingClose = undefined;
      cb(pc.err);
    }
  }

  constructor(wt: WebTransportLike, bidi: WebTransportBidirectionalStreamLike) {
    this.wt = wt;

    this.sigReader = bidi.readable.getReader();
    this.sigWriter = bidi.writable.getWriter();
    this.dgReader = wt.datagrams.readable.getReader();
    this.dgWriter = wt.datagrams.writable.getWriter();
    this.uniStreamReader = wt.incomingUnidirectionalStreams.getReader();

    void this.readSignaling();
    void this.readDatagrams();
    void this.readUniStreams();
    void wt.closed.then(
      () => this.handleClose(undefined),
      (err) => this.handleClose(err instanceof Error ? err : new PiccoloError("transport", String(err))),
    );
  }

  private async readSignaling(): Promise<void> {
    try {
      while (!this.closed) {
        const { value, done } = await this.sigReader.read();
        if (done) break;
        if (!value || value.byteLength === 0) continue;
        // Feed in bounded slices so coalesced frames larger than one chunk drain incrementally.
        for (let off = 0; off < value.byteLength; off += SIGNAL_FEED_CHUNK_BYTES) {
          const slice = value.subarray(off, Math.min(value.byteLength, off + SIGNAL_FEED_CHUNK_BYTES));
          this.frameReader.push(slice);
          for (let frame = this.frameReader.nextFrame(); frame; frame = this.frameReader.nextFrame()) {
            if (this._onFrame) {
              this._onFrame(frame);
              if (this.closed) return;
            } else if (this.pendingFrames.length < MAX_PENDING_SIGNAL_FRAMES) {
              this.pendingFrames.push(frame);
            } else {
              this.handleClose(new PiccoloError("transport", "signaling receive queue full"));
              return;
            }
          }
        }
      }
      if (!this.closed && this.frameReader.bufferedBytes > 0) {
        this.handleClose(new PiccoloError("protocol", "truncated signaling frame at EOF"));
        return;
      }
      this.handleClose(undefined);
    } catch (err) {
      this.handleClose(err instanceof Error ? err : new PiccoloError("transport", String(err)));
    }
  }

  private async readDatagrams(): Promise<void> {
    try {
      while (!this.closed) {
        const { value, done } = await this.dgReader.read();
        if (done) break;
        if (!value || value.byteLength === 0) continue;
        let flowId: number;
        let payload: Uint8Array;
        try {
          ({ flowId, payload } = decodeFlow(value));
        } catch {
          continue;
        }
        try {
          switch (flowId) {
            case FLOW_RTP:
              this.onRTP?.(payload);
              break;
            case FLOW_RTCP:
              this.onRTCP?.(payload);
              break;
            case FLOW_STATS:
              this.onStats?.(payload);
              break;
            case FLOW_EPHEMERAL:
              this.onEphemeral?.(payload);
              break;
            default:
              break;
          }
        } catch {
          // Isolate handler errors so the datagram read loop stays alive.
        }
      }
    } catch (err) {
      if (!this.closed) {
        this.handleClose(err instanceof Error ? err : new PiccoloError("transport", String(err)));
      }
    }
  }

  private async readUniStreams(): Promise<void> {
    try {
      while (!this.closed) {
        const { value, done } = await this.uniStreamReader.read();
        if (done) break;
        if (!value) continue;
        if (this.activeUniReads >= MAX_INCOMING_UNI_STREAMS) {
          void value.cancel().catch(() => {});
          continue;
        }
        this.activeUniReads++;
        void this.consumeUniStream(value).finally(() => {
          this.activeUniReads--;
        });
      }
    } catch (err) {
      if (!this.closed) {
        this.handleClose(err instanceof Error ? err : new PiccoloError("transport", String(err)));
      }
    }
  }

  private async consumeUniStream(stream: ReadableStream<Uint8Array>): Promise<void> {
    const reader = stream.getReader();
    const deadline = Date.now() + UNI_STREAM_TIMEOUT_MS;
    let buf = new Uint8Array(Math.min(4_096, MAX_UNI_STREAM_MESSAGE_BYTES));
    let total = 0;
    let gotFin = false;
    try {
      while (!this.closed) {
        const remaining = deadline - Date.now();
        if (remaining <= 0) {
          await reader.cancel().catch(() => {});
          return;
        }
        const { value, done } = await withTimeout(
          reader.read(),
          remaining,
          "uni-stream read timed out",
          () => void reader.cancel().catch(() => {}),
        );
        if (done) {
          gotFin = true;
          break;
        }
        if (!value || value.byteLength === 0) continue;
        const nextTotal = total + value.byteLength;
        if (nextTotal > MAX_UNI_STREAM_MESSAGE_BYTES) {
          await reader.cancel().catch(() => {});
          return;
        }
        if (nextTotal > buf.byteLength) {
          let nextCap = Math.max(buf.byteLength * 2, 4_096);
          if (nextCap < nextTotal) nextCap = nextTotal;
          if (nextCap > MAX_UNI_STREAM_MESSAGE_BYTES) nextCap = MAX_UNI_STREAM_MESSAGE_BYTES;
          const grown = new Uint8Array(nextCap);
          grown.set(buf.subarray(0, total));
          buf = grown;
        }
        buf.set(value, total);
        total = nextTotal;
      }
      if (!gotFin || this.closed || total === 0) return;
      const out = buf.slice(0, total);
      if (this._onUniFrame) this._onUniFrame(out);
      else if (this.pendingUniFrames.length < MAX_INCOMING_UNI_STREAMS) this.pendingUniFrames.push(out);
    } catch {
      // ignore timed-out or truncated uni-stream
    } finally {
      try {
        reader.releaseLock();
      } catch {
        // releaseLock throws if a read timed out and is still settling.
      }
    }
  }

  sendFrame(frame: Uint8Array): Promise<void> {
    if (this.closed) return Promise.reject(new PiccoloError("closed", "webtransport closed"));
    let encoded: Uint8Array;
    try {
      encoded = encodeVarintFrame(frame);
    } catch (err) {
      return Promise.reject(err instanceof Error ? err : new PiccoloError("invalid_argument", String(err)));
    }
    if (this.sigQueueBytes + encoded.byteLength > MAX_PENDING_SIGNAL_BYTES) {
      return Promise.reject(new PiccoloError("transport", "signal queue full"));
    }
    return new Promise((resolve, reject) => {
      this.sigQueue.push({ frame: encoded, resolve, reject });
      this.sigQueueBytes += encoded.byteLength;
      void this.flushSignaling();
    });
  }

  private async flushSignaling(): Promise<void> {
    if (this.sigFlushing) return;
    this.sigFlushing = true;
    try {
      while (!this.closed && this.sigQueue.length > 0) {
        const item = this.sigQueue.shift()!;
        this.sigQueueBytes -= item.frame.byteLength;
        this.activeSigReject = item.reject;
        try {
          await this.sigWriter.write(item.frame);
          this.activeSigReject = undefined;
          item.resolve();
        } catch (err) {
          this.activeSigReject = undefined;
          const wrapped = err instanceof Error ? err : new PiccoloError("transport", String(err));
          item.reject(wrapped);
          this.handleClose(wrapped);
          return;
        }
      }
    } finally {
      this.activeSigReject = undefined;
      this.sigFlushing = false;
    }
  }

  async sendUniFrame(frame: Uint8Array): Promise<void> {
    if (this.closed) throw new PiccoloError("closed", "webtransport closed");
    if (frame.byteLength === 0 || frame.byteLength > MAX_UNI_STREAM_MESSAGE_BYTES) {
      throw new PiccoloError("invalid_argument", `uni-stream frame size ${frame.byteLength} out of range`);
    }
    if (this.activeUniWrites >= MAX_INCOMING_UNI_STREAMS) {
      throw new PiccoloError("transport", "too many concurrent uni-stream writes");
    }
    this.activeUniWrites++;
    try {
      const ws = await withTimeout(
        this.wt.createUnidirectionalStream(),
        UNI_STREAM_TIMEOUT_MS,
        "uni-stream open timed out",
      );
      const writer = ws.getWriter();
      try {
        await withTimeout(
          (async () => {
            await writer.write(frame);
            await writer.close();
          })(),
          UNI_STREAM_TIMEOUT_MS,
          "uni-stream write timed out",
          () => void writer.abort().catch(() => {}),
        );
      } finally {
        try {
          writer.releaseLock();
        } catch {
          // releaseLock throws if a write timed out and is still settling.
        }
      }
    } finally {
      this.activeUniWrites--;
    }
  }

  private enqueueDatagram(flowId: number, payload: Uint8Array): boolean {
    const maxDg = this.maxDatagramSize;
    if (this.closed || maxDg === 0 || payload.byteLength === 0 || payload.byteLength + 1 > maxDg) {
      return false;
    }
    let frame: Uint8Array;
    try {
      frame = encodeFlow(flowId, payload);
    } catch {
      return false;
    }
    // Keep RTCP/stats/ephemeral datagrams isolated so RTP bursts cannot evict control traffic.
    const queue = flowId === FLOW_RTP ? this.rtpDgQueue : this.ctrlDgQueue;
    if (queue.length >= MAX_PENDING_MEDIA_WRITES) {
      queue.shift();
    }
    queue.push(frame);
    void this.flushDatagrams();
    return true;
  }

  private async flushDatagrams(): Promise<void> {
    if (this.dgFlushing) return;
    this.dgFlushing = true;
    try {
      while (!this.closed && (this.ctrlDgQueue.length > 0 || this.rtpDgQueue.length > 0)) {
        const frame = this.ctrlDgQueue.length > 0 ? this.ctrlDgQueue.shift()! : this.rtpDgQueue.shift()!;
        try {
          await this.dgWriter.write(frame);
        } catch (err) {
          if (!this.closed) {
            this.handleClose(err instanceof Error ? err : new PiccoloError("transport", String(err)));
          }
          return;
        }
      }
    } finally {
      this.dgFlushing = false;
    }
  }

  sendRTP(packet: Uint8Array): boolean {
    return this.enqueueDatagram(FLOW_RTP, packet);
  }

  sendRTCP(packet: Uint8Array): boolean {
    return this.enqueueDatagram(FLOW_RTCP, packet);
  }

  sendStats(frame: Uint8Array): boolean {
    return this.enqueueDatagram(FLOW_STATS, frame);
  }

  sendEphemeral(frame: Uint8Array): boolean {
    return this.enqueueDatagram(FLOW_EPHEMERAL, frame);
  }

  close(): void {
    this.handleClose(undefined);
  }

  private handleClose(err: Error | undefined): void {
    if (this.closed) return;
    this.closed = true;
    const rejectErr = err ?? new PiccoloError("closed", "webtransport closed");
    if (this.activeSigReject) {
      const rej = this.activeSigReject;
      this.activeSigReject = undefined;
      rej(rejectErr);
    }
    while (this.sigQueue.length > 0) {
      const item = this.sigQueue.shift()!;
      item.reject(rejectErr);
    }
    this.sigQueueBytes = 0;
    this.ctrlDgQueue.length = 0;
    this.rtpDgQueue.length = 0;
    this.pendingFrames.length = 0;
    this.pendingUniFrames.length = 0;
    void this.sigReader.cancel().catch(() => {});
    void this.dgReader.cancel().catch(() => {});
    void this.uniStreamReader.cancel().catch(() => {});
    void this.sigWriter.close().catch(() => {});
    void this.dgWriter.close().catch(() => {});
    try {
      this.wt.close({ closeCode: 0, reason: "closed" });
    } catch {
      // ignore close errors on already-closed session
    }
    if (this._onClose) {
      const cb = this._onClose;
      this._onClose = undefined;
      cb(err);
    } else {
      this.pendingClose = { err };
    }
  }
}

/** Browser HTTP/3 WebTransport connector carrying signaling + QUIC datagram media on UDP :443. */
export class WebTransportConnector implements Connector {
  private readonly wsPath: string;
  private readonly dialTimeoutMs: number;
  private readonly wtCtor: WebTransportConstructor | undefined;
  private readonly serverCertificateHashes: WebTransportCertificateHash[] | undefined;
  private readonly transformUrl: ((httpsUrl: string) => string) | undefined;

  constructor(options?: WebTransportConnectorOptions) {
    this.wsPath = options?.wsPath ?? WS_PATH;
    this.dialTimeoutMs = options?.dialTimeoutMs ?? DEFAULT_QUIC_DIAL_TIMEOUT_MS;
    this.wtCtor = options?.WebTransport;
    this.serverCertificateHashes = options?.serverCertificateHashes;
    this.transformUrl = options?.transformUrl;
  }

  async connect(target: string, signal: AbortSignal): Promise<TransportLink> {
    if (signal.aborted) {
      throw new PiccoloError("closed", "dial aborted");
    }
    const Ctor =
      this.wtCtor ??
      (globalThis as unknown as { WebTransport?: WebTransportConstructor }).WebTransport;
    if (!Ctor) {
      throw new PiccoloError("unavailable", "WebTransport is not available in this runtime");
    }
    const parsed = parseConnectorTarget(target, this.wsPath);
    if (!parsed.httpsUrl) {
      throw new PiccoloError("invalid_argument", `WebTransport requires TLS target: "${target}"`);
    }
    const url = this.transformUrl ? this.transformUrl(parsed.httpsUrl) : parsed.httpsUrl;
    const opts = this.serverCertificateHashes
      ? { serverCertificateHashes: this.serverCertificateHashes }
      : undefined;

    const wt = new Ctor(url, opts);
    // Attach rejection handler immediately so failed handshakes never leak unhandled rejections.
    void wt.closed.catch(() => {});
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let rejectDial: ((err: Error) => void) | undefined;
    const onAbort = (): void => {
      if (!settled) {
        rejectDial?.(new PiccoloError("closed", "dial aborted"));
        try {
          wt.close({ closeCode: 0, reason: "aborted" });
        } catch {
          // ignore
        }
      }
    };
    signal.addEventListener("abort", onAbort, { once: true });

    try {
      const bidi = await new Promise<WebTransportBidirectionalStreamLike>((resolve, reject) => {
        rejectDial = reject;
        timer = setTimeout(() => {
          reject(new PiccoloError("timeout", `webtransport dial timed out after ${this.dialTimeoutMs}ms`));
        }, this.dialTimeoutMs);
        wt.ready
          .then(() => {
            if (signal.aborted) {
              throw new PiccoloError("closed", "dial aborted");
            }
            return wt.createBidirectionalStream();
          })
          .then(resolve, reject);
      });
      if (signal.aborted) {
        throw new PiccoloError("closed", "dial aborted");
      }
      settled = true;
      return new WebTransportLink(wt, bidi);
    } catch (err) {
      try {
        wt.close({ closeCode: 0, reason: "dial failed" });
      } catch {
        // ignore
      }
      if (signal.aborted) throw new PiccoloError("closed", "dial aborted");
      if (err instanceof PiccoloError) throw err;
      throw new PiccoloError("transport", err instanceof Error ? err.message : String(err));
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      signal.removeEventListener("abort", onAbort);
    }
  }
}
