import { PiccoloError } from "./errors.ts";
import {
  FLOW_EPHEMERAL,
  FLOW_RTCP,
  FLOW_RTP,
  FLOW_STATS,
  MAX_PENDING_MEDIA_WRITES,
  MAX_TUNNEL_MEDIA_FRAME,
  STATS_FLAG_FINAL,
  STATS_VERSION,
  type TransportKind,
  type TransportLink,
} from "./types.ts";
import { decodeFlow, encodeFlow } from "./wire.ts";

const MAX_PENDING_SIGNAL_BYTES = 512 * 1024;

/** Underlying reliable binary frame transport used by `MediaTunnelLink`. */
export interface ReliableFrameChannel {
  readonly transport: TransportKind;
  onMessage: ((frame: Uint8Array) => void) | undefined;
  onClose: ((error?: Error) => void) | undefined;
  canSendMedia?(): boolean;
  send(frame: Uint8Array): Promise<void>;
  close(): void;
}

/**
 * Wraps a reliable frame channel (TLS/TCP or WSS) so signaling and media share
 * one connection using `[flow_id][payload]` (`0x00=RTP`, `0x01=RTCP`, `0x02=QST1`,
 * `0x03=ephemeral`), with strict signaling write priority and a bounded cap-64
 * non-blocking media queue.
 */
export class MediaTunnelLink implements TransportLink {
  readonly transport: TransportKind;
  readonly mediaCapable = true;
  readonly maxDatagramSize = MAX_TUNNEL_MEDIA_FRAME;
  readonly usesDatagrams = false;

  private _onFrame: ((frame: Uint8Array) => void) | undefined;
  onRTP: ((packet: Uint8Array) => void) | undefined;
  onRTCP: ((packet: Uint8Array) => void) | undefined;
  onStats: ((frame: Uint8Array) => void) | undefined;
  onEphemeral: ((frame: Uint8Array) => void) | undefined;
  private _onClose: ((error?: Error) => void) | undefined;

  private readonly pendingFrames: Uint8Array[] = [];
  private pendingClose: { err: Error | undefined } | undefined;

  private readonly channel: ReliableFrameChannel;
  private readonly signalQueue: Array<{
    frame: Uint8Array;
    resolve: () => void;
    reject: (err: Error) => void;
  }> = [];
  private signalQueueBytes = 0;
  private readonly mediaQueue: Uint8Array[] = [];
  private flushing = false;
  private closed = false;

  get onFrame(): ((frame: Uint8Array) => void) | undefined {
    return this._onFrame;
  }
  set onFrame(cb: ((frame: Uint8Array) => void) | undefined) {
    this._onFrame = cb;
    if (cb && this.pendingFrames.length > 0) {
      const queued = this.pendingFrames.splice(0);
      for (const f of queued) {
        this._onFrame?.(f);
      }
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

  constructor(channel: ReliableFrameChannel) {
    this.channel = channel;
    this.transport = channel.transport;
    channel.onMessage = (frame) => this.handleIncoming(frame);
    channel.onClose = (err) => this.handleClose(err);
  }

  private handleIncoming(frame: Uint8Array): void {
    if (frame.length === 0) return;
    const tag = frame[0]!;
    if (tag < 0x08) {
      let decoded: { flowId: number; payload: Uint8Array };
      try {
        decoded = decodeFlow(frame);
      } catch {
        return;
      }
      switch (decoded.flowId) {
        case FLOW_RTP:
          this.onRTP?.(decoded.payload);
          break;
        case FLOW_RTCP:
          this.onRTCP?.(decoded.payload);
          break;
        case FLOW_STATS:
          this.onStats?.(decoded.payload);
          break;
        case FLOW_EPHEMERAL:
          this.onEphemeral?.(decoded.payload);
          break;
      }
      return;
    }
    if (this._onFrame) {
      this._onFrame(frame);
    } else if (this.pendingFrames.length < 64) {
      this.pendingFrames.push(frame);
    }
  }

  private handleClose(err?: Error): void {
    if (this.closed) return;
    this.closed = true;
    const closeErr = err ?? new PiccoloError("closed", "transport closed");
    while (this.signalQueue.length > 0) {
      const sig = this.signalQueue.shift()!;
      this.signalQueueBytes -= sig.frame.byteLength;
      sig.reject(closeErr);
    }
    this.signalQueueBytes = 0;
    this.mediaQueue.length = 0;
    if (this._onClose) {
      this._onClose(err);
    } else {
      this.pendingClose = { err };
    }
  }

  sendFrame(frame: Uint8Array): Promise<void> {
    if (this.closed) {
      return Promise.reject(new PiccoloError("closed", "transport closed"));
    }
    if (this.signalQueueBytes + frame.byteLength > MAX_PENDING_SIGNAL_BYTES) {
      return Promise.reject(new PiccoloError("transport", "signaling write queue full"));
    }
    this.signalQueueBytes += frame.byteLength;
    return new Promise((resolve, reject) => {
      this.signalQueue.push({ frame, resolve, reject });
      this.scheduleFlush();
    });
  }

  private enqueueMedia(flowId: number, payload: Uint8Array): boolean {
    if (this.closed || payload.length === 0 || payload.length > this.maxDatagramSize) {
      return false;
    }
    if (this.channel.canSendMedia && !this.channel.canSendMedia()) {
      return false;
    }
    if (this.mediaQueue.length >= MAX_PENDING_MEDIA_WRITES) {
      if (flowId === FLOW_RTP) {
        return false;
      }
      // Evict the oldest RTP datagram so RTCP, QST1, and ephemeral control frames get through under load.
      const rtpIdx = this.mediaQueue.findIndex((buf) => buf[0] === FLOW_RTP);
      if (rtpIdx < 0) {
        return false;
      }
      this.mediaQueue.splice(rtpIdx, 1);
    }
    this.mediaQueue.push(encodeFlow(flowId, payload));
    this.scheduleFlush();
    return true;
  }

  sendRTP(packet: Uint8Array): boolean {
    return this.enqueueMedia(FLOW_RTP, packet);
  }

  sendRTCP(packet: Uint8Array): boolean {
    return this.enqueueMedia(FLOW_RTCP, packet);
  }

  sendStats(frame: Uint8Array): boolean {
    if (
      frame.length > 0 &&
      (frame[0]! >>> 4) === STATS_VERSION &&
      (frame[0]! & STATS_FLAG_FINAL) !== 0
    ) {
      if (this.closed || frame.length > this.maxDatagramSize) {
        return false;
      }
      if (this.channel.canSendMedia && !this.channel.canSendMedia()) {
        return false;
      }
      const encoded = encodeFlow(FLOW_STATS, frame);
      let splicedBytes = 0;
      for (const queued of this.mediaQueue) {
        if (queued.byteLength > 0 && queued[0] === FLOW_STATS) {
          splicedBytes += queued.byteLength;
        }
      }
      if (this.signalQueueBytes + splicedBytes + encoded.byteLength > MAX_PENDING_SIGNAL_BYTES) {
        return false;
      }
      // Splice queued FLOW_STATS frames ahead of FINAL so stats stay in order on the wire.
      let write = 0;
      for (let i = 0; i < this.mediaQueue.length; i++) {
        const queued = this.mediaQueue[i]!;
        if (queued.byteLength > 0 && queued[0] === FLOW_STATS) {
          this.signalQueueBytes += queued.byteLength;
          this.signalQueue.push({ frame: queued, resolve: () => {}, reject: () => {} });
        } else {
          this.mediaQueue[write++] = queued;
        }
      }
      this.mediaQueue.length = write;
      // Route final QST1 through signalQueue so Close never overtakes it on the wire.
      this.signalQueueBytes += encoded.byteLength;
      this.signalQueue.push({ frame: encoded, resolve: () => {}, reject: () => {} });
      this.scheduleFlush();
      return true;
    }
    return this.enqueueMedia(FLOW_STATS, frame);
  }

  sendEphemeral(frame: Uint8Array): boolean {
    return this.enqueueMedia(FLOW_EPHEMERAL, frame);
  }

  private scheduleFlush(): void {
    if (this.flushing || this.closed) return;
    this.flushing = true;
    void this.flushLoop();
  }

  private async flushLoop(): Promise<void> {
    try {
      while (!this.closed) {
        // Strict signaling priority: drain all queued control frames before media.
        const sig = this.signalQueue.shift();
        if (sig) this.signalQueueBytes -= sig.frame.byteLength;
        const frame = sig?.frame ?? this.mediaQueue.shift();
        if (!frame) break;
        try {
          await this.channel.send(frame);
          sig?.resolve();
        } catch (err) {
          const e = err instanceof Error ? err : new PiccoloError("transport", String(err));
          sig?.reject(e);
          this.handleClose(e);
          this.channel.close();
          return;
        }
      }
    } finally {
      this.flushing = false;
      if (!this.closed && (this.signalQueue.length > 0 || this.mediaQueue.length > 0)) {
        this.scheduleFlush();
      }
    }
  }

  close(): void {
    if (this.closed) return;
    // The flush loop may be parked on an in-flight write, so hand queued control
    // frames (e.g. LEAVE) to the channel now; anything left in the queue is dropped.
    for (const sig of this.signalQueue.splice(0)) {
      this.channel.send(sig.frame).then(sig.resolve, sig.reject);
    }
    this.signalQueueBytes = 0;
    this.channel.close();
    this.handleClose();
  }
}
