// Protocol constants matching `stream.video.sfu.piccolo` and Rust `media-signal`.

export const ALPN = "stream-sfu-v2";
export const WS_PATH = "/signal/v2";

export const MAX_MESSAGE_BYTES = 64 * 1024;
export const MAX_TUNNEL_MEDIA_FRAME = 1400;
export const MAX_PENDING_MEDIA_WRITES = 64;
export const MAX_PENDING_EVENTS = 256;

// QUIC datagram flow IDs (strict canonical 1-byte encodings).
export const FLOW_RTP = 0;
export const FLOW_RTCP = 1;
export const FLOW_STATS = 2;
export const FLOW_EPHEMERAL = 3;

export const MAX_UNI_STREAM_MESSAGE_BYTES = 256 * 1024 + 128;
export const MAX_INCOMING_UNI_STREAMS = 16;

// QST1 bounds.
export const MAX_STATS_TRACKS = 16;
export const STATS_VERSION = 1;
export const STATS_FLAG_FINAL = 0x01;

export const DEFAULT_OPUS_PAYLOAD_TYPE = 111;
export const DEFAULT_OPUS_FMTP = "minptime=10;useinbandfec=1";
export const DEFAULT_OPUS_CLOCK_RATE = 48_000;
export const DEFAULT_OPUS_CHANNELS = 1;

export const TrackType = {
  Unspecified: 0,
  Audio: 1,
  Video: 2,
  ScreenShare: 3,
  ScreenShareAudio: 4,
} as const;
export type TrackType = (typeof TrackType)[keyof typeof TrackType] | (number & {});

export const CodecId = {
  Unspecified: 0,
  Opus: 1,
  Vp8: 2,
  H264: 3,
  Vp9: 4,
  Av1: 5,
  Pcmu: 6,
  Pcma: 7,
} as const;
export type CodecId = (typeof CodecId)[keyof typeof CodecId] | (number & {});

export const TrackUnpublishReason = {
  Unspecified: 0,
  UserMuted: 1,
  PermissionRevoked: 2,
  Moderation: 3,
  UnsupportedCodec: 4,
} as const;
export type TrackUnpublishReason =
  | (typeof TrackUnpublishReason)[keyof typeof TrackUnpublishReason]
  | (number & {});

export const CloseCode = {
  Unspecified: 0,
  Leave: 1,
  Replaced: 2,
  Kicked: 3,
  CallEnded: 4,
  Drain: 5,
  ResumeExpired: 6,
  Unauthorized: 7,
  Forbidden: 8,
  CallFull: 9,
  E2eeRequired: 10,
  StaleGeneration: 11,
  Invalid: 12,
  Unavailable: 13,
} as const;
export type CloseCode = (typeof CloseCode)[keyof typeof CloseCode] | (number & {});

export const ClientState = {
  Idle: "idle",
  Connecting: "connecting",
  Attached: "attached",
  Handover: "handover",
  Reconnecting: "reconnecting",
  Closed: "closed",
} as const;
export type ClientState = (typeof ClientState)[keyof typeof ClientState];

export const TransportKind = {
  Quic: "quic",
  Tcp: "tcp",
  Ws: "ws",
} as const;
export type TransportKind = (typeof TransportKind)[keyof typeof TransportKind];

export const TransportMode = {
  Auto: "auto",
  Quic: "quic",
  Tcp: "tcp",
  Ws: "ws",
} as const;
export type TransportMode = (typeof TransportMode)[keyof typeof TransportMode];

export interface ClientDetails {
  sdk?: string;
  sdkVersion?: string;
  os?: string;
  device?: string;
}

export interface Encoding {
  codec: CodecId;
  payloadType: number;
  rtxPayloadType?: number;
  redPayloadType?: number;
  clockRate?: number;
  channels?: number;
  dtx?: boolean;
  fmtp?: string;
}

export interface Layer {
  ssrc: number;
  rtxSsrc?: number;
  rid?: string;
  width?: number;
  height?: number;
  fps?: number;
  maxBitrateBps?: number;
  inactive?: boolean;
}

export interface Track {
  trackId: number;
  trackType: TrackType;
  muted?: boolean;
  paused?: boolean;
  encodings: Encoding[];
  layers: Layer[];
}

export interface TrackSubscription {
  participantId?: number;
  trackId?: number;
  rid?: string;
  width?: number;
  height?: number;
  maxFps?: number;
  sessionId?: string;
  trackType?: TrackType;
}

export interface CallGrants {
  canPublishAudio: boolean;
  canPublishVideo: boolean;
  canScreenshare: boolean;
}

export interface PublishLayer {
  rid: string;
  active: boolean;
  maxBitrateBps: number;
  scaleResolutionDownByBits: number;
  scalabilityMode: string;
}

export interface AudioBitrate {
  profile: number;
  maxBitrateBps: number;
}

export interface PublishOption {
  trackType: TrackType;
  codec: CodecId;
  maxBitrateBps: number;
  maxWidth: number;
  maxHeight: number;
  maxFps: number;
  paused: boolean;
  layers: PublishLayer[];
  trackId: number;
  audioBitrates: AudioBitrate[];
  degradationPreference: number;
}

export interface RemoteMute {
  trackId: number;
  reason: TrackUnpublishReason;
}

export interface InboundTrack {
  receiverId: number;
  participantId: number;
  trackId: number;
  paused: boolean;
  ssrc: number;
  rtxSsrc: number;
}

export interface InboundTracks {
  isSnapshot: boolean;
  tracks: InboundTrack[];
  removedReceiverIds: number[];
}

export interface SessionUpdate {
  grants?: CallGrants;
  publishOptions?: PublishOption[];
  remoteMutes: RemoteMute[];
  inboundTracks?: InboundTracks;
  resumeToken?: Uint8Array;
  resumeTtlSeconds?: number;
}

export interface ParticipantMetadata {
  name?: string;
  image?: string;
  roles: string[];
  custom?: Uint8Array;
  joinedAtOffsetSeconds?: number;
}

export interface ParticipantView {
  readonly participantId: number;
  readonly backstage: boolean;
  readonly userId: string;
  readonly sessionId: string;
  readonly tracks: readonly Track[] | undefined;
  readonly metadata: ParticipantMetadata | undefined;
}

export interface CallSnapshot {
  readonly epoch: number;
  readonly version: number;
  readonly truncated: boolean;
  readonly total: number;
  readonly anonymous: number;
  readonly pins: readonly number[];
  readonly participants: readonly ParticipantView[];
}

export interface CallStateDelta {
  readonly epoch: number;
  readonly version: number;
  readonly isSnapshot: boolean;
  readonly truncated: boolean;
  readonly total: number;
  readonly anonymous: number;
  readonly pinsChanged: boolean;
  readonly pins: readonly number[];
  readonly upserted: readonly ParticipantView[];
  readonly removed: readonly number[];
}

export interface TrackRoute {
  readonly participantId: number;
  readonly trackId: number;
  readonly receiverId: number;
  readonly layerIndex: number;
  readonly isRtx: boolean;
}

export interface ResolvedMediaRoute {
  readonly participantId: number;
  readonly trackId: number;
  readonly receiverId: number;
  readonly layerIndex: number;
  readonly isRtx: boolean;
  readonly isRed: boolean;
  readonly trackType: TrackType;
  readonly codec: CodecId;
  readonly payloadType: number;
}

export interface AttachedInfo {
  readonly sessionId: string;
  readonly selfParticipantId: number;
  readonly epoch: number;
  readonly startedAtUnix: number;
  readonly e2eeEnabled: boolean;
  readonly generation: number;
  readonly url: string;
  readonly transport: TransportKind;
  readonly mediaCapable: boolean;
  readonly sessionUpdate: SessionUpdate | undefined;
}

export interface CustomEvent {
  readonly name: string;
  readonly data: Uint8Array;
}

export interface TrackRxStats {
  trackId: number;
  sourceEpoch: number;
  playedMs: number;
  concealedMs: number;
  underruns: number;
  bufferMs: number;
  packetsLost: number;
  packetsRecovered: number;
}

export interface AudioHealthStats {
  maxGlitchMs: number;
  uplinkDrops: number;
}

export interface StatsReport {
  seq: number;
  isFinal?: boolean;
  tracks: TrackRxStats[];
  health?: AudioHealthStats;
}

export interface RtpPacket {
  readonly version: number;
  readonly padding: boolean;
  readonly extension: boolean;
  readonly marker: boolean;
  readonly payloadType: number;
  readonly sequenceNumber: number;
  readonly timestamp: number;
  readonly ssrc: number;
  readonly csrcs: readonly number[];
  readonly extensionProfile: number | undefined;
  readonly extensionData: Uint8Array | undefined;
  readonly payload: Uint8Array;
}

export interface InboundAudioFrame {
  readonly route: ResolvedMediaRoute;
  readonly participant: ParticipantView | undefined;
  readonly packet: RtpPacket;
  readonly raw: Uint8Array;
  readonly isRecovered?: boolean;
}

export type CallEvent =
  | { type: "state_changed"; from: ClientState; to: ClientState }
  | { type: "attached"; info: AttachedInfo }
  | { type: "state_updated"; delta: CallStateDelta; snapshot: CallSnapshot }
  | { type: "session_update"; update: SessionUpdate }
  | { type: "custom_event"; event: CustomEvent; reliable: boolean }
  | { type: "closed"; code: CloseCode }
  | { type: "error"; error: Error };

export interface MediaSink {
  onRTP?(packet: Uint8Array): void;
  onRTCP?(packet: Uint8Array): void;
  onStats?(report: StatsReport): void;
  onEphemeral?(frame: Uint8Array): void;
}

export type TokenProvider = (signal: AbortSignal) => Promise<Uint8Array | string> | Uint8Array | string;

export interface TransportLink {
  readonly transport: TransportKind;
  readonly mediaCapable: boolean;
  readonly maxDatagramSize: number;
  readonly usesDatagrams: boolean;
  onFrame: ((frame: Uint8Array) => void) | undefined;
  onUniFrame?: ((frame: Uint8Array) => void) | undefined;
  onRTP: ((packet: Uint8Array) => void) | undefined;
  onRTCP: ((packet: Uint8Array) => void) | undefined;
  onStats: ((frame: Uint8Array) => void) | undefined;
  onEphemeral: ((frame: Uint8Array) => void) | undefined;
  onClose: ((error?: Error) => void) | undefined;
  sendFrame(frame: Uint8Array): Promise<void>;
  sendUniFrame?(frame: Uint8Array): Promise<void>;
  sendRTP(packet: Uint8Array): boolean;
  sendRTCP(packet: Uint8Array): boolean;
  sendStats(frame: Uint8Array): boolean;
  sendEphemeral(frame: Uint8Array): boolean;
  close(): void;
}

export interface Connector {
  connect(target: string, signal: AbortSignal): Promise<TransportLink>;
}
