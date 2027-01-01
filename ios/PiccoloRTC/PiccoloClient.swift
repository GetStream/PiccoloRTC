import Foundation
import QuicAudioSignalCore

/// High-level, Swift 6 strict-concurrency-clean iOS Signal v2 + QUIC media client
/// backed by Rust `media-signal-ffi` (`media_signal::engine::SignalEngine`).
///
/// Concurrency & ownership model:
/// - All Rust FFI and `Network.framework` operations execute strictly on `engineQueue`.
/// - All application callbacks and `AsyncStream<CallEvent>` yields execute in order
///   on a separate serial `callbackQueue`, so callbacks may safely call any synchronous
///   state getter (`state`, `generation`, `capabilities`, `resolveSSRC`, etc.).
/// - A queue-owned `Core` object holds the native handle, transport manager, and timer.
///   `deinit` uses a `DispatchSpecificKey` to avoid deadlocking if the final reference drops
///   on `engineQueue`.
public final class PiccoloClient: @unchecked Sendable {
    public let events: AsyncStream<CallEvent>

    let engineQueue = DispatchQueue(label: "io.getstream.piccolo.engine", qos: .userInitiated)
    private let engineQueueKey = DispatchSpecificKey<Bool>()
    private let callbackQueue = DispatchQueue(label: "io.getstream.piccolo.callbacks")
    let core: Core

    final class Core: @unchecked Sendable {
        let handle: OpaquePointer
        let transport: PiccoloTransportManager
        var callbacks: ClientCallbacks
        let callbackQueue: DispatchQueue
        let continuation: AsyncStream<CallEvent>.Continuation
        let requireMediaCapable: Bool
        var nowMs: () -> UInt64

        var tickTimer: DispatchSourceTimer?
        var eventScratch = [CChar](repeating: 0, count: 4096)
        var tunneledScratch = [UInt8](repeating: 0, count: 1500)
        var closed = false
        var isDraining = false
        var drainPending = false
        let onTerminal: (@Sendable () -> Void)?
        let onNetworkChange: (@Sendable () -> Void)?
        var pendingUniCompletion: ((Error?) -> Void)?
        var sessionByPID: [UInt32: String] = [:]
        var drainingSessionByPID: [UInt32: String] = [:]
        var activeLinkID: UInt32 = 0
        var drainingLinkID: UInt32 = 0
        var activeGeneration: UInt32 = 0
        var drainingGeneration: UInt32 = 0
        var activeEpoch: UInt32 = 0

        static let maxPreAttachUniFramesPerLink = 16
        var pendingUniFrames: [UInt32: [Data]] = [:]

        private static let maxInboundRTPQueue = 256
        private static let maxInboundRTCPQueue = 64
        private static let maxInboundMediaBatch = 64
        static let maxOutboundRTPQueue = 24
        static let maxOutboundRTCPQueue = 16
        static let maxOutboundMediaAgeNs: UInt64 = 300_000_000
        private static let maxOutboundDrainBatch = 32

        struct OutboundMediaItem {
            let data: Data
            let enqueuedNs: UInt64
        }

        private let inboundMediaLock = UnfairLock()
        private var inboundRTPQueue = BoundedRing<InboundRTPPacket>(capacity: maxInboundRTPQueue)
        private var inboundRTCPQueue = BoundedRing<Data>(capacity: maxInboundRTCPQueue)
        private var inboundMediaDrainScheduled = false
        private var mediaRTPCallback: ((InboundRTPPacket) -> Void)?
        private var mediaRTCPCallback: ((Data) -> Void)?

        private let outboundMediaLock = UnfairLock()
        private var outboundClosed = false
        private var outboundRTPQueue = BoundedRing<OutboundMediaItem>(capacity: maxOutboundRTPQueue)
        private var outboundRTCPQueue = BoundedRing<Data>(capacity: maxOutboundRTCPQueue)
        private var outboundMediaDrainScheduled = false
        private var onOutboundMediaDrop: (@Sendable () -> Void)?

        struct TransportSnapshot: Sendable {
            var transport: TransportKind?
            var mediaCapable: Bool
            var maxMediaDatagramSize: Int
        }

        private let transportSnapshotLock = UnfairLock()
        private var _transportSnapshot = TransportSnapshot(transport: nil, mediaCapable: false, maxMediaDatagramSize: 0)

        func cachedTransportSnapshot() -> TransportSnapshot {
            transportSnapshotLock.withLock { _transportSnapshot }
        }

        func updateTransportSnapshot() {
            let snap: TransportSnapshot
            if closed {
                snap = TransportSnapshot(transport: nil, mediaCapable: false, maxMediaDatagramSize: 0)
            } else {
                let tr = TransportKind(rawTransport: qa_signal_active_transport(handle))
                let engineMediaCap = qa_signal_media_capable(handle)
                let mediaLinkID = qa_signal_active_link_id(handle)
                let usable = (engineMediaCap && mediaLinkID != 0)
                    ? transport.usableDatagramSize(for: mediaLinkID)
                    : 0
                // MediaEngine::encode_frame accounts for the 1-byte QUIC flow prefix itself.
                let maxMedia = usable
                snap = TransportSnapshot(
                    transport: tr,
                    mediaCapable: engineMediaCap && usable > 0,
                    maxMediaDatagramSize: maxMedia
                )
            }
            transportSnapshotLock.withLock { _transportSnapshot = snap }
        }

        func resolvePublisherSession(_ participantID: UInt32, generation: UInt32) -> String {
            if generation != 0, activeGeneration != 0, generation < activeGeneration {
                guard drainingGeneration != 0, generation == drainingGeneration else {
                    return ""
                }
                return drainingSessionByPID[participantID] ?? ""
            }
            return sessionByPID[participantID] ?? ""
        }

        func bufferPreAttachUniFrame(linkID: UInt32, data: Data) {
            var queue = pendingUniFrames[linkID] ?? []
            if queue.count >= Self.maxPreAttachUniFramesPerLink {
                queue.removeFirst()
            }
            queue.append(data)
            pendingUniFrames[linkID] = queue
        }

        func enqueueInboundRTP(_ pkt: InboundRTPPacket) {
            let shouldSchedule = inboundMediaLock.withLock { () -> Bool in
                guard mediaRTPCallback != nil else { return false }
                inboundRTPQueue.pushOverwriteOldest(pkt)
                if !inboundMediaDrainScheduled {
                    inboundMediaDrainScheduled = true
                    return true
                }
                return false
            }
            if shouldSchedule {
                callbackQueue.async { [weak self] in self?.drainInboundMediaBatch() }
            }
        }

        func enqueueInboundRTCP(_ data: Data) {
            let shouldSchedule = inboundMediaLock.withLock { () -> Bool in
                guard mediaRTCPCallback != nil else { return false }
                inboundRTCPQueue.pushOverwriteOldest(data)
                if !inboundMediaDrainScheduled {
                    inboundMediaDrainScheduled = true
                    return true
                }
                return false
            }
            if shouldSchedule {
                callbackQueue.async { [weak self] in self?.drainInboundMediaBatch() }
            }
        }

        private func drainInboundMediaBatch() {
            enum NextInbound {
                case rtcp(Data, ((Data) -> Void)?)
                case rtp(InboundRTPPacket, ((InboundRTPPacket) -> Void)?)
                case empty
            }
            var processed = 0
            while processed < Self.maxInboundMediaBatch {
                let next: NextInbound = inboundMediaLock.withLock {
                    if let rtcp = inboundRTCPQueue.pop() {
                        return .rtcp(rtcp, mediaRTCPCallback)
                    } else if let rtp = inboundRTPQueue.pop() {
                        return .rtp(rtp, mediaRTPCallback)
                    } else {
                        inboundMediaDrainScheduled = false
                        return .empty
                    }
                }
                switch next {
                case let .rtcp(rtcp, cb):
                    processed += 1
                    cb?(rtcp)
                case let .rtp(rtp, cb):
                    processed += 1
                    cb?(rtp)
                case .empty:
                    return
                }
            }
            let hasMore = inboundMediaLock.withLock {
                let more = !inboundRTCPQueue.isEmpty || !inboundRTPQueue.isEmpty
                if !more {
                    inboundMediaDrainScheduled = false
                }
                return more
            }
            if hasMore {
                callbackQueue.async { [weak self] in self?.drainInboundMediaBatch() }
            }
        }

        init(
            handle: OpaquePointer,
            transport: PiccoloTransportManager,
            callbacks: ClientCallbacks,
            callbackQueue: DispatchQueue,
            continuation: AsyncStream<CallEvent>.Continuation,
            requireMediaCapable: Bool,
            onTerminal: (@Sendable () -> Void)? = nil,
            onNetworkChange: (@Sendable () -> Void)? = nil
        ) {
            self.handle = handle
            self.transport = transport
            self.callbacks = callbacks
            self.callbackQueue = callbackQueue
            self.continuation = continuation
            self.requireMediaCapable = requireMediaCapable
            self.onTerminal = onTerminal
            self.onNetworkChange = onNetworkChange
            self.mediaRTPCallback = callbacks.onInboundRTP
            self.mediaRTCPCallback = callbacks.onInboundRTCP
            let start = DispatchTime.now().uptimeNanoseconds
            nowMs = { (DispatchTime.now().uptimeNanoseconds &- start) / 1_000_000 }
        }

        func setOutboundMediaDropHandler(_ handler: (@Sendable () -> Void)?) {
            outboundMediaLock.withLock { onOutboundMediaDrop = handler }
        }

        func enqueueOutboundMedia(_ data: Data, rtcp: Bool, engineQueue: DispatchQueue) -> Bool {
            let snap = cachedTransportSnapshot()
            guard snap.mediaCapable else { return false }
            if snap.maxMediaDatagramSize > 0 {
                let checkedSize = snap.transport == .quic ? (data.count + 1) : data.count
                if checkedSize > snap.maxMediaDatagramSize {
                    return false
                }
            }
            let result: (accepted: Bool, evicted: Bool, dropHandler: (@Sendable () -> Void)?, shouldSchedule: Bool) =
                outboundMediaLock.withLock {
                    if outboundClosed {
                        return (false, false, nil, false)
                    }
                    var evicted = false
                    var dropHandler: (@Sendable () -> Void)?
                    if rtcp {
                        outboundRTCPQueue.pushOverwriteOldest(data)
                    } else {
                        evicted = outboundRTPQueue.isFull
                        dropHandler = evicted ? onOutboundMediaDrop : nil
                        outboundRTPQueue.pushOverwriteOldest(
                            OutboundMediaItem(data: data, enqueuedNs: DispatchTime.now().uptimeNanoseconds)
                        )
                    }
                    var shouldSchedule = false
                    if !outboundMediaDrainScheduled {
                        outboundMediaDrainScheduled = true
                        shouldSchedule = true
                    }
                    return (true, evicted, dropHandler, shouldSchedule)
                }
            guard result.accepted else { return false }
            if result.evicted {
                result.dropHandler?()
            }
            if result.shouldSchedule {
                engineQueue.async { [weak self] in self?.drainOutboundMedia(engineQueue: engineQueue) }
            }
            return true
        }

        func drainOutboundMedia(engineQueue: DispatchQueue) {
            enum NextOutbound {
                case rtcp(Data)
                case rtp(OutboundMediaItem, (@Sendable () -> Void)?)
                case empty
            }
            var processed = 0
            while processed < Self.maxOutboundDrainBatch {
                let next: NextOutbound = outboundMediaLock.withLock {
                    if outboundClosed || closed {
                        outboundRTPQueue.clear()
                        outboundRTCPQueue.clear()
                        outboundMediaDrainScheduled = false
                        return .empty
                    }
                    if let rtcp = outboundRTCPQueue.pop() {
                        return .rtcp(rtcp)
                    } else if let rtp = outboundRTPQueue.pop() {
                        return .rtp(rtp, onOutboundMediaDrop)
                    } else {
                        outboundMediaDrainScheduled = false
                        return .empty
                    }
                }
                switch next {
                case let .rtcp(rtcp):
                    processed += 1
                    _ = rtcp.withUnsafeBytes {
                        sendMediaOnEngineQueue($0.bindMemory(to: UInt8.self), rtcp: true, engineQueue: engineQueue)
                    }
                case let .rtp(rtp, dropHandler):
                    processed += 1
                    let nowNs = DispatchTime.now().uptimeNanoseconds
                    if nowNs >= rtp.enqueuedNs && (nowNs - rtp.enqueuedNs) > Self.maxOutboundMediaAgeNs {
                        dropHandler?()
                        continue
                    }
                    let res = rtp.data.withUnsafeBytes {
                        sendMediaOnEngineQueue($0.bindMemory(to: UInt8.self), rtcp: false, engineQueue: engineQueue)
                    }
                    if case .dropped = res {
                        dropHandler?()
                    }
                case .empty:
                    return
                }
            }
            let hasMore = outboundMediaLock.withLock {
                let more = !outboundClosed && !closed && (!outboundRTCPQueue.isEmpty || !outboundRTPQueue.isEmpty)
                if !more {
                    outboundMediaDrainScheduled = false
                }
                return more
            }
            if hasMore {
                engineQueue.async { [weak self] in self?.drainOutboundMedia(engineQueue: engineQueue) }
            }
        }

        func sendMediaOnEngineQueue(
            _ packet: UnsafeBufferPointer<UInt8>,
            rtcp: Bool,
            engineQueue: DispatchQueue
        ) -> SendResult {
            guard !closed else { return .dropped(.closed) }
            drain(engineQueue: engineQueue)
            if let err = preflightMediaDatagram(payloadBytes: packet.count, requireAttached: rtcp) {
                return .dropped(err)
            }
            let tr = TransportKind(rawTransport: qa_signal_active_transport(handle))
            let send = rtcp ? qa_signal_send_rtcp : qa_signal_send_rtp
            guard send(handle, packet.baseAddress, packet.count) else {
                return .dropped(.mediaUnavailable(transport: tr))
            }
            return drainSubmittedMedia(transport: tr, engineQueue: engineQueue)
        }

        func preflightMediaDatagram(
            payloadBytes: Int?,
            requireAttached: Bool = true,
            requireDatagrams: Bool = false
        ) -> PiccoloError? {
            guard !closed else { return .closed }
            let tr = TransportKind(rawTransport: qa_signal_active_transport(handle))
            if requireAttached {
                let st = qa_signal_state(handle)
                guard st == QA_SIGNAL_STATE_ATTACHED.rawValue || st == QA_SIGNAL_STATE_HANDOVER.rawValue else {
                    return .mediaUnavailable(transport: tr)
                }
            }
            guard qa_signal_media_capable(handle) else {
                return .mediaUnavailable(transport: tr)
            }
            if requireDatagrams && tr != .quic {
                return .mediaUnavailable(transport: tr)
            }
            let linkID = qa_signal_active_link_id(handle)
            let usable = linkID != 0 ? transport.usableDatagramSize(for: linkID) : 0
            guard usable > 0 else {
                return .mediaUnavailable(transport: tr)
            }
            if linkID != 0 && transport.isMediaQueueFull(linkID: linkID) {
                return .transportFailed("media queue full")
            }
            if let bytes = payloadBytes {
                // QUIC datagrams count the 1-byte flow ID prefix against usableDatagramFrameSize;
                // TCP/WSS tunnels allow a full MAX_TUNNEL_MEDIA_FRAME (1,400-byte) payload before the prefix.
                let checkedSize = tr == .quic ? (bytes + 1) : bytes
                if checkedSize > usable {
                    return .datagramTooLarge(size: checkedSize, max: usable)
                }
            }
            return nil
        }

        func shutdownTerminal() {
            guard !closed else { return }
            closed = true
            transportSnapshotLock.withLock {
                _transportSnapshot = TransportSnapshot(transport: nil, mediaCapable: false, maxMediaDatagramSize: 0)
            }
            tickTimer?.cancel()
            tickTimer = nil
            transport.stopAll()
            pendingUniFrames.removeAll()
            inboundMediaLock.withLock {
                inboundRTPQueue.clear()
                inboundRTCPQueue.clear()
                mediaRTPCallback = nil
                mediaRTCPCallback = nil
                inboundMediaDrainScheduled = false
            }
            outboundMediaLock.withLock {
                outboundClosed = true
                outboundRTPQueue.clear()
                outboundRTCPQueue.clear()
                outboundMediaDrainScheduled = false
                onOutboundMediaDrop = nil
            }
            let terminal = onTerminal
            callbacks = ClientCallbacks()
            let cont = continuation
            callbackQueue.async {
                terminal?()
                cont.finish()
            }
        }

        func destroyHandle() {
            shutdownTerminal()
            qa_signal_free(handle)
        }

        func emitEvent(_ ev: CallEvent) {
            let cb = callbacks.onEvent
            let cont = continuation
            callbackQueue.async {
                cont.yield(ev)
                cb?(ev)
            }
        }

        private func executeCommand(
            kind: Int32,
            linkID: UInt32,
            rawTransport: UInt32,
            reqID: UInt64,
            data: () -> Data,
            closedLinkIDs: inout Set<UInt32>,
            coalescedCustom: inout [CallEvent],
            engineQueue: DispatchQueue
        ) -> SendResult? {
            switch kind {
            case Int32(QA_SIGNAL_CMD_DIAL.rawValue):
                let payload = data()
                if !payload.isEmpty,
                   let urlStr = String(data: payload, encoding: .utf8),
                   let tr = TransportKind(rawTransport: rawTransport) {
                    transport.dial(linkID: linkID, urlString: urlStr, transport: tr)
                }
            case Int32(QA_SIGNAL_CMD_SEND_STREAM.rawValue), Int32(QA_SIGNAL_CMD_SEND_DATAGRAM.rawValue):
                let result = kind == Int32(QA_SIGNAL_CMD_SEND_STREAM.rawValue)
                    ? transport.sendStream(linkID: linkID, data: data())
                    : transport.sendDatagram(linkID: linkID, data: data())
                if case let .dropped(err) = result {
                    if let cb = callbacks.onDatagramDropped { callbackQueue.async { cb(err) } }
                }
                return result
            case Int32(QA_SIGNAL_CMD_SEND_UNI_STREAM.rawValue):
                let cb = pendingUniCompletion
                pendingUniCompletion = nil
                transport.sendUniStream(linkID: linkID, data: data(), completion: cb)
            case Int32(QA_SIGNAL_CMD_CUSTOM_EVENT.rawValue):
                if let ev = CallEvent.decodeCustomEvent(bytes: data()) {
                    coalescedCustom.append(ev)
                }
            case Int32(QA_SIGNAL_CMD_CLOSE_LINK.rawValue):
                closedLinkIDs.insert(linkID)
                pendingUniFrames.removeValue(forKey: linkID)
                if drainingLinkID != 0, linkID == drainingLinkID {
                    drainingSessionByPID.removeAll(keepingCapacity: true)
                    drainingLinkID = 0
                    drainingGeneration = 0
                }
                transport.closeLink(linkID: linkID)
                updateTransportSnapshot()
            case Int32(QA_SIGNAL_CMD_REQUEST_TOKEN.rawValue):
                let payload = data()
                let reason = payload.isEmpty ? "join" : (String(data: payload, encoding: .utf8) ?? "join")
                requestToken(reqID: reqID, reason: reason, engineQueue: engineQueue)
            default:
                break
            }
            return nil
        }

        func drainSubmittedMedia(transport activeTransport: TransportKind?, engineQueue: DispatchQueue) -> SendResult {
            var cmd = QASignalCommand()
            var coalescedCustom: [CallEvent] = []
            var closedLinkIDs = Set<UInt32>()
            var result: SendResult?
            while !closed {
                let kind = qa_signal_poll_command(handle, &cmd)
                if kind == Int32(QA_SIGNAL_CMD_NONE.rawValue) { break }
                let ownedPayload: () -> Data = {
                    (cmd.data != nil && cmd.len > 0)
                        ? Data(bytes: cmd.data!, count: cmd.len)
                        : Data()
                }
                if let res = executeCommand(
                    kind: kind,
                    linkID: cmd.link_id,
                    rawTransport: cmd.transport,
                    reqID: cmd.req_id,
                    data: ownedPayload,
                    closedLinkIDs: &closedLinkIDs,
                    coalescedCustom: &coalescedCustom,
                    engineQueue: engineQueue
                ), result == nil || cmd.link_id == activeLinkID {
                    result = res
                }
            }
            for custom in coalescedCustom {
                emitEvent(custom)
            }
            if drainPending && !closed {
                drain(engineQueue: engineQueue)
            }
            return result ?? .dropped(.mediaUnavailable(transport: activeTransport))
        }

        @discardableResult
        func drain(engineQueue: DispatchQueue) -> SendResult {
            var submission = SendResult.accepted
            if isDraining {
                drainPending = true
                return .accepted
            }
            isDraining = true
            defer {
                isDraining = false
                drainPending = false
            }

            var cmd = QASignalCommand()

            repeat {
                drainPending = false
                var coalescedCustom: [CallEvent] = []
                var closedLinkIDs = Set<UInt32>()

                while !closed {
                    let kind = qa_signal_poll_command(handle, &cmd)
                    if kind == Int32(QA_SIGNAL_CMD_NONE.rawValue) { break }
                    let ownedPayload: () -> Data = {
                        (cmd.data != nil && cmd.len > 0)
                            ? Data(bytes: cmd.data!, count: cmd.len)
                            : Data()
                    }
                    if let res = executeCommand(
                        kind: kind,
                        linkID: cmd.link_id,
                        rawTransport: cmd.transport,
                        reqID: cmd.req_id,
                        data: ownedPayload,
                        closedLinkIDs: &closedLinkIDs,
                        coalescedCustom: &coalescedCustom,
                        engineQueue: engineQueue
                    ), cmd.link_id == activeLinkID, case .dropped = res {
                        submission = res
                    }
                }

                while !closed {
                    let n = qa_signal_poll_event(handle, &eventScratch, eventScratch.count)
                    if n == 0 { break }
                    if n >= eventScratch.count {
                        eventScratch = [CChar](repeating: 0, count: n + 256)
                        continue
                    }
                    let json = String(cString: eventScratch)
                    let events = CallEvent.parseEvents(json: json)
                    var broke = false
                    for ev in events {
                        if case let .attached(info) = ev {
                            let nextActiveID = qa_signal_active_link_id(handle)
                            let epochChanged = activeEpoch != 0 && info.epoch != 0 && info.epoch != activeEpoch
                            if activeLinkID != 0, nextActiveID != 0, activeLinkID != nextActiveID {
                                if !closedLinkIDs.contains(activeLinkID) && !epochChanged {
                                    drainingLinkID = activeLinkID
                                    drainingGeneration = activeGeneration
                                    drainingSessionByPID = sessionByPID
                                } else {
                                    drainingLinkID = 0
                                    drainingGeneration = 0
                                    drainingSessionByPID.removeAll(keepingCapacity: true)
                                }
                            }
                            if epochChanged {
                                sessionByPID.removeAll(keepingCapacity: true)
                            }
                            activeLinkID = nextActiveID
                            activeGeneration = info.generation
                            if info.epoch != 0 {
                                activeEpoch = info.epoch
                            }
                            updateTransportSnapshot()
                            if nextActiveID != 0, let buffered = pendingUniFrames.removeValue(forKey: nextActiveID) {
                                for frame in buffered {
                                    frame.withUnsafeBytes { raw in
                                        qa_signal_on_uni_frame(
                                            handle, nextActiveID,
                                            raw.bindMemory(to: UInt8.self).baseAddress, raw.count,
                                            nowMs()
                                        )
                                    }
                                }
                                drainPending = true
                            }
                        }
                        if case let .stateChanged(_, to) = ev, to == .reconnecting {
                            drainingLinkID = 0
                            drainingGeneration = 0
                            drainingSessionByPID.removeAll(keepingCapacity: true)
                            updateTransportSnapshot()
                        }
                        if case let .callState(cs) = ev {
                            sessionByPID.removeAll(keepingCapacity: true)
                            for p in cs.participants where !p.sessionID.isEmpty {
                                sessionByPID[p.participantID] = p.sessionID
                            }
                        }
                        if case let .attached(info) = ev, requireMediaCapable {
                            let activeGen = qa_signal_generation(handle)
                            if activeGen != 0, activeGen == info.generation {
                                let usable = activeLinkID != 0 ? transport.usableDatagramSize(for: activeLinkID) : 0
                                if !info.mediaCapable || usable <= 0 {
                                    emitEvent(.error(
                                        code: "media_unavailable",
                                        message: "attached over \(info.transport.rawValue) without usable media capacity"
                                    ))
                                    qa_signal_leave(handle, nowMs())
                                    drainPending = true
                                    broke = true
                                    break
                                }
                            }
                        }
                        if case .closed = ev {
                            drainingSessionByPID.removeAll(keepingCapacity: true)
                            sessionByPID.removeAll(keepingCapacity: true)
                            pendingUniFrames.removeAll()
                            activeLinkID = 0
                            drainingLinkID = 0
                            activeGeneration = 0
                            drainingGeneration = 0
                            activeEpoch = 0
                            transportSnapshotLock.withLock {
                                _transportSnapshot = TransportSnapshot(transport: nil, mediaCapable: false, maxMediaDatagramSize: 0)
                            }
                            for custom in coalescedCustom {
                                emitEvent(custom)
                            }
                            coalescedCustom.removeAll()
                            emitEvent(ev)
                            shutdownTerminal()
                            broke = true
                            break
                        }
                        emitEvent(ev)
                    }
                    if broke { break }
                }
                if !coalescedCustom.isEmpty {
                    for custom in coalescedCustom {
                        emitEvent(custom)
                    }
                }
            } while drainPending && !closed
            return submission
        }

        func classifyAndDispatchDatagram(
            linkID: UInt32,
            base: UnsafePointer<UInt8>,
            count: Int,
            sourceData: Data? = nil
        ) -> Bool {
            var dgRes = QASignalDatagramResult(
                kind: 0,
                link_id: 0,
                generation: 0,
                ssrc: 0,
                payload_type: 0,
                has_route: false,
                _pad: (0, 0),
                route: QASignalTrackRoute(
                    participant_id: 0,
                    track_id: 0,
                    receiver_id: 0,
                    layer_index: 0,
                    track_type: 0,
                    codec: 0,
                    payload_type: 0,
                    is_rtx: false,
                    is_red: false,
                    _pad: 0
                ),
                payload: nil,
                payload_len: 0
            )
            let kind = qa_signal_classify_datagram(handle, linkID, base, count, &dgRes)
            switch kind {
            case Int32(QA_SIGNAL_DG_RTP.rawValue):
                if callbacks.onInboundRTP != nil, let ptr = dgRes.payload, dgRes.payload_len > 0 {
                    let pktBytes: Data
                    if let sourceData {
                        let offset = base.distance(to: ptr)
                        if offset >= 0 && offset + dgRes.payload_len <= sourceData.count {
                            let start = sourceData.startIndex + offset
                            pktBytes = sourceData[start..<(start + dgRes.payload_len)]
                        } else {
                            pktBytes = Data(bytes: ptr, count: dgRes.payload_len)
                        }
                    } else {
                        pktBytes = Data(bytes: ptr, count: dgRes.payload_len)
                    }
                    let arrivalMs = DispatchTime.now().uptimeNanoseconds / 1_000_000
                    let ingressIsQUIC = transport.transportKind(for: linkID).map { $0 == .quic }
                    let pkt = InboundRTPPacket(
                        generation: dgRes.generation,
                        ssrc: dgRes.ssrc,
                        payloadType: dgRes.payload_type,
                        participantID: dgRes.has_route ? dgRes.route.participant_id : 0,
                        trackID: dgRes.has_route ? dgRes.route.track_id : 0,
                        receiverID: dgRes.has_route ? dgRes.route.receiver_id : 0,
                        layerIndex: dgRes.has_route ? dgRes.route.layer_index : 0,
                        trackType: dgRes.has_route ? (TrackType(rawValue: dgRes.route.track_type) ?? .unspecified) : .unspecified,
                        codec: dgRes.has_route ? (CodecId(rawValue: dgRes.route.codec) ?? .unspecified) : .unspecified,
                        isRTX: dgRes.has_route && dgRes.route.is_rtx,
                        isRED: dgRes.has_route && dgRes.route.is_red,
                        publisherSessionID: dgRes.has_route ? resolvePublisherSession(dgRes.route.participant_id, generation: dgRes.generation) : "",
                        data: pktBytes,
                        arrivalMs: arrivalMs,
                        isQUIC: ingressIsQUIC
                    )
                    enqueueInboundRTP(pkt)
                }
                return false
            case Int32(QA_SIGNAL_DG_RTCP.rawValue):
                if callbacks.onInboundRTCP != nil, let ptr = dgRes.payload, dgRes.payload_len > 0 {
                    let rtcpBytes: Data
                    if let sourceData {
                        let offset = base.distance(to: ptr)
                        if offset >= 0 && offset + dgRes.payload_len <= sourceData.count {
                            let start = sourceData.startIndex + offset
                            rtcpBytes = sourceData[start..<(start + dgRes.payload_len)]
                        } else {
                            rtcpBytes = Data(bytes: ptr, count: dgRes.payload_len)
                        }
                    } else {
                        rtcpBytes = Data(bytes: ptr, count: dgRes.payload_len)
                    }
                    enqueueInboundRTCP(rtcpBytes)
                }
                return false
            case Int32(QA_SIGNAL_DG_CUSTOM_EVENT.rawValue):
                return true
            default:
                return false
            }
        }

        func drainTunneledMedia() {
            var outLinkID: UInt32 = 0
            let maxScratch = PiccoloTransportManager.maxTunneledMediaFrame + 16
            while !closed {
                let n = tunneledScratch.withUnsafeMutableBufferPointer { buf in
                    qa_signal_poll_tunneled_media(handle, &outLinkID, buf.baseAddress, buf.count)
                }
                if n == 0 { break }
                if n > tunneledScratch.count {
                    guard n <= maxScratch else { break }
                    tunneledScratch = [UInt8](repeating: 0, count: n)
                    continue
                }
                _ = tunneledScratch.withUnsafeBufferPointer { buf in
                    guard let base = buf.baseAddress else { return false }
                    return classifyAndDispatchDatagram(linkID: outLinkID, base: base, count: n)
                }
            }
        }

        private func requestToken(reqID: UInt64, reason: String, engineQueue: DispatchQueue) {
            guard let provider = callbacks.tokenProvider else {
                _ = qa_signal_fail_token(handle, reqID, nowMs())
                drainPending = true
                return
            }
            callbackQueue.async { [weak self] in
                guard let core = self else { return }
                provider(reason) { [weak core] token in
                    engineQueue.async { [weak core] in
                        guard let core, !core.closed else { return }
                        if let token, !token.isEmpty {
                            token.withUnsafeBytes { raw in
                                _ = qa_signal_supply_token(
                                    core.handle,
                                    reqID,
                                    raw.bindMemory(to: UInt8.self).baseAddress,
                                    raw.count,
                                    core.nowMs()
                                )
                            }
                        } else {
                            _ = qa_signal_fail_token(core.handle, reqID, core.nowMs())
                        }
                        core.drain(engineQueue: engineQueue)
                    }
                }
            }
        }
    }

    public convenience init(
        options: ClientOptions = .init(),
        callbacks: ClientCallbacks = .init()
    ) throws {
        try self.init(options: options, callbacks: callbacks, onTerminal: nil, onNetworkChange: nil)
    }

    init(
        options: ClientOptions,
        callbacks: ClientCallbacks,
        onTerminal: (@Sendable () -> Void)?,
        onNetworkChange: (@Sendable () -> Void)?
    ) throws {
        if options.e2ee {
            throw PiccoloError.e2eeUnsupported
        }
        if options.transportMode == .quic && !PiccoloTransportManager.supportsQUICDatagrams {
            throw PiccoloError.invalidArgument("QUIC datagrams require iOS 16 or later")
        }
        let (stream, streamCont) = AsyncStream<CallEvent>.makeStream(bufferingPolicy: .bufferingNewest(256))
        self.events = stream

        let codecRaw: [UInt32] = options.codecs.map(\.rawValue)
        let created: OpaquePointer? = codecRaw.withUnsafeBufferPointer { cPtr in
            var cfg = QASignalConfig(
                struct_size: UInt32(MemoryLayout<QASignalConfig>.size),
                transport_mode: options.transportMode.rawValue,
                include_metadata: options.includeMetadata,
                e2ee: false,
                allow_cross_host_migrate: options.allowCrossHostMigrate,
                has_token_provider: callbacks.tokenProvider != nil,
                wants_state_snapshots: options.wantsStateSnapshots,
                wants_state_deltas: options.wantsStateDeltas,
                _pad: (0, 0),
                reconnect_backoff_ms: options.reconnectBackoffMs,
                max_backoff_ms: options.maxBackoffMs,
                max_retries: options.maxRetries,
                attach_timeout_ms: options.attachTimeoutMs,
                token_timeout_ms: options.tokenTimeoutMs,
                _pad2: 0,
                codecs: cPtr.baseAddress,
                codecs_len: cPtr.count
            )
            return qa_signal_new(&cfg)
        }
        guard let handle = created else {
            streamCont.finish()
            throw PiccoloError.initializationFailed
        }

        let transport = PiccoloTransportManager(queue: engineQueue, pinnedAnchor: options.pinnedAnchor)
        let core = Core(
            handle: handle,
            transport: transport,
            callbacks: callbacks,
            callbackQueue: callbackQueue,
            continuation: streamCont,
            requireMediaCapable: options.requireMediaCapable,
            onTerminal: onTerminal,
            onNetworkChange: onNetworkChange
        )
        self.core = core
        engineQueue.setSpecific(key: engineQueueKey, value: true)

        let eq = engineQueue
        transport.onConnected = { [weak core] linkID in
            guard let core, !core.closed else { return }
            qa_signal_on_link_connected(core.handle, linkID, core.nowMs())
            core.drain(engineQueue: eq)
            core.updateTransportSnapshot()
        }
        transport.onClosed = { [weak core] linkID, code in
            guard let core, !core.closed else { return }
            core.pendingUniFrames.removeValue(forKey: linkID)
            qa_signal_on_link_failed(core.handle, linkID, code.rawValue, core.nowMs())
            core.drain(engineQueue: eq)
            core.updateTransportSnapshot()
        }
        transport.onStreamBytes = { [weak core] linkID, data in
            guard let core, !core.closed else { return }
            data.withUnsafeBytes { raw in
                qa_signal_on_stream_bytes(
                    core.handle, linkID, raw.bindMemory(to: UInt8.self).baseAddress, raw.count, core.nowMs()
                )
            }
            core.drain(engineQueue: eq)
            core.drainTunneledMedia()
        }
        transport.onUniFrame = { [weak core] linkID, data in
            guard let core, !core.closed else { return }
            let st = qa_signal_state(core.handle)
            let isLiveActive = linkID == core.activeLinkID
                && (st == ConnectionState.attached.rawValue || st == ConnectionState.handover.rawValue)
            if !isLiveActive && linkID != core.drainingLinkID {
                core.bufferPreAttachUniFrame(linkID: linkID, data: data)
                return
            }
            data.withUnsafeBytes { raw in
                qa_signal_on_uni_frame(
                    core.handle, linkID, raw.bindMemory(to: UInt8.self).baseAddress, raw.count, core.nowMs()
                )
            }
            core.drain(engineQueue: eq)
        }
        transport.onWSMessage = { [weak core] linkID, data in
            guard let core, !core.closed else { return }
            if let first = data.first, first < 0x08 {
                // Flows 0..3 are tunneled over WS; reserved 0x04..0x07 are ignored safely.
                guard first <= 0x03 else { return }
                let needsDrain = data.withUnsafeBytes { raw -> Bool in
                    guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return false }
                    return core.classifyAndDispatchDatagram(linkID: linkID, base: base, count: raw.count, sourceData: data)
                }
                if needsDrain {
                    core.drain(engineQueue: eq)
                }
                return
            }
            data.withUnsafeBytes { raw in
                qa_signal_on_ws_message(
                    core.handle, linkID, raw.bindMemory(to: UInt8.self).baseAddress, raw.count, core.nowMs()
                )
            }
            core.drain(engineQueue: eq)
        }
        // Zero-copy datagram classification directly into caller's Data buffer.
        transport.onDatagram = { [weak core] linkID, data in
            guard let core, !core.closed else { return }
            let needsDrain = data.withUnsafeBytes { raw -> Bool in
                guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return false }
                return core.classifyAndDispatchDatagram(linkID: linkID, base: base, count: raw.count, sourceData: data)
            }
            if needsDrain {
                core.drain(engineQueue: eq)
            }
        }
        transport.onDatagramError = { [weak core] _, err in
            guard let core, !core.closed else { return }
            core.updateTransportSnapshot()
            guard let cb = core.callbacks.onDatagramDropped else { return }
            core.callbackQueue.async { cb(err) }
        }
        transport.onPath = { [weak core] online, network, addresses in
            guard let core, !core.closed else { return }
            qa_signal_network_path(core.handle, online, network, addresses, core.nowMs())
            core.drain(engineQueue: eq)
        }
        transport.onViability = { [weak core] linkID, viable in
            guard let core, !core.closed else { return }
            qa_signal_on_link_viability(core.handle, linkID, viable, core.nowMs())
            core.drain(engineQueue: eq)
        }
        transport.onBetterPath = { [weak core] in
            guard let core, !core.closed else { return }
            core.onNetworkChange?()
            qa_signal_network_changed(core.handle, core.nowMs())
            core.drain(engineQueue: eq)
        }

        let timer = DispatchSource.makeTimerSource(queue: engineQueue)
        timer.schedule(deadline: .now() + .milliseconds(15), repeating: .milliseconds(15))
        timer.setEventHandler { [weak core] in
            guard let core, !core.closed else { return }
            qa_signal_tick(core.handle, core.nowMs())
            core.drain(engineQueue: eq)
        }
        timer.resume()
        core.tickTimer = timer
        transport.startPathMonitor()
    }

    deinit {
        let c = core
        if DispatchQueue.getSpecific(key: engineQueueKey) == true {
            c.destroyHandle()
        } else {
            engineQueue.sync {
                c.destroyHandle()
            }
        }
    }

    // MARK: - Queue-Aware Helpers

    private func onEngineQueueSync<T>(_ body: (Core) -> T) -> T {
        if DispatchQueue.getSpecific(key: engineQueueKey) == true {
            return body(core)
        }
        return engineQueue.sync { body(core) }
    }

    private func onEngineQueueAsync<T: Sendable>(_ body: @escaping @Sendable (Core, DispatchQueue) throws -> T) async throws -> T {
        let c = core
        let eq = engineQueue
        return try await withCheckedThrowingContinuation { cont in
            eq.async {
                do {
                    cont.resume(returning: try body(c, eq))
                } catch {
                    cont.resume(throwing: error)
                }
            }
        }
    }

    // MARK: - Validation & Throwing Async Lifecycle / Control API

    private static func validateNoNUL(_ value: String, field: String) throws {
        if value.utf8.contains(0) {
            throw PiccoloError.invalidArgument("\(field) must not contain NUL bytes")
        }
    }

    private static func dupCString(_ value: String, field: String) throws -> UnsafeMutablePointer<CChar> {
        try validateNoNUL(value, field: field)
        guard let ptr = strdup(value) else {
            throw PiccoloError.invalidArgument("failed to copy \(field)")
        }
        return ptr
    }

    /// Pre-warm the transport connection while idle so `join()` skips handshake RTT.
    public func preconnect(url: String) async throws {
        try Self.validateNoNUL(url, field: "url")
        try await onEngineQueueAsync { core, eq in
            guard !core.closed else { throw PiccoloError.closed }
            let rc: Int32 = url.withCString { urlPtr in
                qa_signal_preconnect(core.handle, urlPtr, core.nowMs())
            }
            guard rc == 0 else {
                throw rc == -2 ? PiccoloError.invalidState : PiccoloError.invalidArgument("preconnect failed (\(rc))")
            }
            core.drain(engineQueue: eq)
        }
    }

    public func join(
        url: String,
        callCID: String,
        token: Data = Data(),
        unifiedSessionID: String? = nil
    ) async throws {
        try Self.validateNoNUL(url, field: "url")
        try Self.validateNoNUL(callCID, field: "callCID")
        if let usid = unifiedSessionID {
            try Self.validateNoNUL(usid, field: "unifiedSessionID")
        }
        try await onEngineQueueAsync { core, eq in
            guard !core.closed else { throw PiccoloError.closed }
            let rc: Int32 = url.withCString { urlPtr in
                callCID.withCString { cidPtr in
                    let callWithUSID: (UnsafePointer<CChar>?) -> Int32 = { usidPtr in
                        token.withUnsafeBytes { tokRaw in
                            qa_signal_join(
                                core.handle,
                                urlPtr,
                                cidPtr,
                                tokRaw.bindMemory(to: UInt8.self).baseAddress,
                                tokRaw.count,
                                usidPtr,
                                core.nowMs()
                            )
                        }
                    }
                    if let usid = unifiedSessionID {
                        return usid.withCString { callWithUSID($0) }
                    }
                    return callWithUSID(nil)
                }
            }
            guard rc == 0 else {
                throw rc == -2 ? PiccoloError.invalidState : PiccoloError.invalidArgument("join failed (\(rc))")
            }
            core.drain(engineQueue: eq)
        }
    }

    public func publish(tracks: [TrackSpec]) async throws {
        for t in tracks {
            if let fmtp = t.fmtp { try Self.validateNoNUL(fmtp, field: "fmtp") }
            if let rid = t.rid { try Self.validateNoNUL(rid, field: "rid") }
        }
        try await onEngineQueueAsync { core, eq in
            guard !core.closed else { throw PiccoloError.closed }
            var cTracks: [QuicAudioSignalCore.QASignalTrackSpec] = []
            cTracks.reserveCapacity(tracks.count)
            var keptStrings: [UnsafeMutablePointer<CChar>] = []
            defer { keptStrings.forEach { free($0) } }

            for t in tracks {
                let fmtpPtr = try t.fmtp.map { try Self.dupCString($0, field: "fmtp") }
                if let p = fmtpPtr { keptStrings.append(p) }
                let ridPtr = try t.rid.map { try Self.dupCString($0, field: "rid") }
                if let p = ridPtr { keptStrings.append(p) }
                cTracks.append(QuicAudioSignalCore.QASignalTrackSpec(
                    track_id: t.trackID,
                    track_type: t.trackType.rawValue,
                    muted: t.muted,
                    paused: t.paused,
                    _pad: (0, 0),
                    codec: t.codec.rawValue,
                    payload_type: t.payloadType,
                    rtx_payload_type: t.rtxPayloadType,
                    red_payload_type: t.redPayloadType,
                    clock_rate: t.clockRate,
                    channels: t.channels,
                    dtx: t.dtx,
                    _pad2: (0, 0, 0),
                    ssrc: t.ssrc,
                    rtx_ssrc: t.rtxSSRC,
                    fmtp: fmtpPtr,
                    rid: ridPtr
                ))
            }
            let rc = cTracks.withUnsafeBufferPointer { ptr in
                qa_signal_publish(core.handle, ptr.baseAddress, ptr.count, core.nowMs())
            }
            guard rc == 0 else {
                throw PiccoloError.invalidArgument("publish failed (\(rc))")
            }
            core.drain(engineQueue: eq)
        }
    }

    public func subscribe(subscriptions: [Subscription]) async throws {
        for s in subscriptions {
            if let sess = s.sessionID { try Self.validateNoNUL(sess, field: "sessionID") }
            if let rid = s.rid { try Self.validateNoNUL(rid, field: "rid") }
        }
        try await onEngineQueueAsync { core, eq in
            guard !core.closed else { throw PiccoloError.closed }
            var cSubs: [QuicAudioSignalCore.QASignalSubscription] = []
            cSubs.reserveCapacity(subscriptions.count)
            var keptStrings: [UnsafeMutablePointer<CChar>] = []
            defer { keptStrings.forEach { free($0) } }

            for s in subscriptions {
                let sessPtr = try s.sessionID.map { try Self.dupCString($0, field: "sessionID") }
                if let p = sessPtr { keptStrings.append(p) }
                let ridPtr = try s.rid.map { try Self.dupCString($0, field: "rid") }
                if let p = ridPtr { keptStrings.append(p) }
                cSubs.append(QuicAudioSignalCore.QASignalSubscription(
                    participant_id: s.participantID,
                    track_id: s.trackID,
                    track_type: s.trackType.rawValue,
                    width: s.width,
                    height: s.height,
                    max_fps: s.maxFPS,
                    session_id: sessPtr,
                    rid: ridPtr
                ))
            }
            let rc = cSubs.withUnsafeBufferPointer { ptr in
                qa_signal_subscribe(core.handle, ptr.baseAddress, ptr.count, core.nowMs())
            }
            guard rc == 0 else {
                throw PiccoloError.invalidArgument("subscribe failed (\(rc))")
            }
            core.drain(engineQueue: eq)
        }
    }

    public func setMuted(trackID: UInt32, muted: Bool) async throws {
        try await onEngineQueueAsync { core, eq in
            guard !core.closed else { throw PiccoloError.closed }
            let rc = qa_signal_set_muted(core.handle, trackID, muted, core.nowMs())
            guard rc == 0 else {
                throw PiccoloError.invalidArgument("setMuted failed (\(rc))")
            }
            core.drain(engineQueue: eq)
        }
    }

    public func networkChanged() {
        let c = core
        let eq = engineQueue
        eq.async {
            guard !c.closed else { return }
            qa_signal_network_changed(c.handle, c.nowMs())
            c.drain(engineQueue: eq)
        }
    }

    public func leave() async {
        let c = core
        let eq = engineQueue
        await withCheckedContinuation { cont in
            eq.async {
                if !c.closed {
                    qa_signal_leave(c.handle, c.nowMs())
                    c.drain(engineQueue: eq)
                    c.shutdownTerminal()
                }
                cont.resume()
            }
        }
    }

    // MARK: - Media Submission (explicit result, never silent drop)

    private func preflightMediaDatagram(
        core: Core,
        payloadBytes: Int?,
        requireAttached: Bool = true,
        requireDatagrams: Bool = false
    ) -> PiccoloError? {
        core.preflightMediaDatagram(
            payloadBytes: payloadBytes,
            requireAttached: requireAttached,
            requireDatagrams: requireDatagrams
        )
    }

    @discardableResult
    public func sendRTP(_ packet: Data) -> SendResult {
        packet.withUnsafeBytes { sendMedia($0.bindMemory(to: UInt8.self), rtcp: false) }
    }

    @discardableResult
    public func sendRTCP(_ packet: Data) -> SendResult {
        packet.withUnsafeBytes { sendMedia($0.bindMemory(to: UInt8.self), rtcp: true) }
    }

    func enqueueRTPAsync(_ packet: Data) -> Bool {
        core.enqueueOutboundMedia(packet, rtcp: false, engineQueue: engineQueue)
    }

    func enqueueRTCPAsync(_ packet: Data) -> Bool {
        core.enqueueOutboundMedia(packet, rtcp: true, engineQueue: engineQueue)
    }

    func setOutboundMediaDropHandler(_ handler: (@Sendable () -> Void)?) {
        core.setOutboundMediaDropHandler(handler)
    }

    func sendMedia(_ packet: UnsafeBufferPointer<UInt8>, rtcp: Bool) -> SendResult {
        onEngineQueueSync { core in
            core.sendMediaOnEngineQueue(packet, rtcp: rtcp, engineQueue: engineQueue)
        }
    }

    @discardableResult
    public func sendStats(
        seq: UInt64,
        isFinal: Bool,
        tracks: [RxStats],
        health: AudioHealth = .init()
    ) -> SendResult {
        onEngineQueueSync { core in
            if let err = preflightMediaDatagram(core: core, payloadBytes: nil) {
                return .dropped(err)
            }
            var cTracks = tracks.map { $0.toC() }
            if cTracks.count > 16 {
                cTracks.removeSubrange(16...)
            }
            var cHealth = health.toC()
            while true {
                let count = cTracks.count
                let ok = cTracks.withUnsafeBufferPointer { ptr in
                    qa_signal_send_stats(core.handle, seq, isFinal, ptr.baseAddress, count, &cHealth)
                }
                if ok {
                    return core.drain(engineQueue: engineQueue)
                }
                if count == 0 {
                    let tr = TransportKind(rawTransport: qa_signal_active_transport(core.handle))
                    return .dropped(.mediaUnavailable(transport: tr))
                }
                cTracks.removeLast()
            }
        }
    }

    public func sendEvent(name: String, data: Data) async throws {
        let nameLen = name.utf8.count
        guard nameLen >= 1 && nameLen <= 64, !name.utf8.contains(0) else {
            throw PiccoloError.invalidArgument("event name must be 1..64 UTF-8 bytes without NUL")
        }
        guard data.count <= 256 * 1024 else {
            throw PiccoloError.invalidArgument("reliable event data exceeds 262144 bytes")
        }
        let c = core
        let eq = engineQueue
        try await withCheckedThrowingContinuation { (cont: CheckedContinuation<Void, Error>) in
            eq.async {
                guard !c.closed else {
                    cont.resume(throwing: PiccoloError.closed)
                    return
                }
                let activeLinkID = qa_signal_active_link_id(c.handle)
                if activeLinkID != 0,
                   let tr = c.transport.transportKind(for: activeLinkID),
                   tr == .tcp || tr == .ws {
                    let needed = PiccoloTransportManager.reliableEventWireBytes(
                        nameBytes: nameLen,
                        dataBytes: data.count,
                        transport: tr
                    )
                    guard c.transport.canQueueSignal(linkID: activeLinkID, bytes: needed) else {
                        cont.resume(throwing: PiccoloError.transportFailed("signal queue full"))
                        return
                    }
                }
                c.pendingUniCompletion = { err in
                    if let err {
                        cont.resume(throwing: err)
                    } else {
                        cont.resume()
                    }
                }
                let rc = name.withCString { namePtr in
                    data.withUnsafeBytes { raw in
                        qa_signal_send_event(
                            c.handle,
                            namePtr,
                            raw.bindMemory(to: UInt8.self).baseAddress,
                            raw.count,
                            true
                        )
                    }
                }
                guard rc == QA_SIGNAL_OK else {
                    c.pendingUniCompletion = nil
                    if rc == -3 { cont.resume(throwing: PiccoloError.closed); return }
                    if rc == -1 { cont.resume(throwing: PiccoloError.invalidArgument("invalid custom event")); return }
                    cont.resume(throwing: PiccoloError.invalidState)
                    return
                }
                let res = c.drain(engineQueue: eq)
                if let leftover = c.pendingUniCompletion {
                    c.pendingUniCompletion = nil
                    if case let .dropped(err) = res {
                        leftover(err)
                    } else {
                        leftover(nil)
                    }
                }
            }
        }
    }

    @discardableResult
    public func sendUnreliableEvent(name: String, data: Data) -> SendResult {
        let nameLen = name.utf8.count
        guard nameLen >= 1 && nameLen <= 64, !name.utf8.contains(0) else {
            return .dropped(.invalidArgument("event name must be 1..64 UTF-8 bytes without NUL"))
        }
        guard data.count <= 1100 else {
            return .dropped(.invalidArgument("unreliable event data exceeds 1100 bytes"))
        }
        return onEngineQueueSync { core in
            guard !core.closed else { return .dropped(.closed) }
            let rawWireLen = 1 + nameLen + data.count
            if let err = preflightMediaDatagram(core: core, payloadBytes: rawWireLen) {
                return .dropped(err)
            }
            let rc = name.withCString { namePtr in
                data.withUnsafeBytes { raw in
                    qa_signal_send_event(
                        core.handle,
                        namePtr,
                        raw.bindMemory(to: UInt8.self).baseAddress,
                        raw.count,
                        false
                    )
                }
            }
            guard rc == QA_SIGNAL_OK else {
                if rc == -3 { return .dropped(.closed) }
                if rc == -1 { return .dropped(.invalidArgument("invalid custom event")) }
                let tr = TransportKind(rawTransport: qa_signal_active_transport(core.handle))
                return .dropped(.mediaUnavailable(transport: tr))
            }
            return core.drain(engineQueue: engineQueue)
        }
    }

    // MARK: - Queue-Aware Synchronous State Queries

    public var state: ConnectionState {
        onEngineQueueSync { core in
            guard !core.closed else { return .closed }
            return ConnectionState(rawValue: qa_signal_state(core.handle)) ?? .closed
        }
    }

    public var generation: UInt32 {
        onEngineQueueSync { core in
            guard !core.closed else { return 0 }
            return qa_signal_generation(core.handle)
        }
    }

    func cachedIsQUIC() -> Bool {
        core.cachedTransportSnapshot().transport == .quic
    }

    func cachedMediaCapable() -> Bool {
        core.cachedTransportSnapshot().mediaCapable
    }

    func cachedMaxMediaDatagramSize() -> Int {
        let snap = core.cachedTransportSnapshot()
        return snap.mediaCapable ? snap.maxMediaDatagramSize : 0
    }

    public var capabilities: TransportCapabilities {
        onEngineQueueSync { core in
            guard !core.closed else {
                return TransportCapabilities(transport: nil, mediaCapable: false, usableDatagramSize: 0, url: "")
            }
            let rawTr = qa_signal_active_transport(core.handle)
            let tr = TransportKind(rawTransport: rawTr)
            let st = qa_signal_state(core.handle)
            let attached = st == QA_SIGNAL_STATE_ATTACHED.rawValue || st == QA_SIGNAL_STATE_HANDOVER.rawValue
            let engineMediaCap = attached && qa_signal_media_capable(core.handle)
            let activeLinkID = qa_signal_active_link_id(core.handle)
            let usable = (engineMediaCap && activeLinkID != 0)
                ? core.transport.usableDatagramSize(for: activeLinkID)
                : 0
            let urlLen = qa_signal_active_url(core.handle, nil, 0)
            var urlBuf = [CChar](repeating: 0, count: urlLen + 1)
            let got = qa_signal_active_url(core.handle, &urlBuf, urlBuf.count)
            let url = got <= urlLen ? String(cString: urlBuf) : ""
            return TransportCapabilities(
                transport: tr,
                mediaCapable: engineMediaCap && usable > 0,
                usableDatagramSize: usable,
                url: url
            )
        }
    }

    public func resolveSSRC(_ ssrc: UInt32) -> TrackRoute? {
        onEngineQueueSync { core in
            guard !core.closed else { return nil }
            var raw = QASignalTrackRoute(
                participant_id: 0, track_id: 0, receiver_id: 0, layer_index: 0,
                track_type: 0, codec: 0, payload_type: 0, is_rtx: false, is_red: false, _pad: 0
            )
            guard qa_signal_resolve_ssrc(core.handle, ssrc, &raw) else { return nil }
            return TrackRoute(raw: raw)
        }
    }

    public func resolveSSRCMedia(_ ssrc: UInt32, payloadType: UInt8) -> TrackRoute? {
        onEngineQueueSync { core in
            guard !core.closed else { return nil }
            var raw = QASignalTrackRoute(
                participant_id: 0, track_id: 0, receiver_id: 0, layer_index: 0,
                track_type: 0, codec: 0, payload_type: 0, is_rtx: false, is_red: false, _pad: 0
            )
            guard qa_signal_resolve_ssrc_media(core.handle, ssrc, payloadType, &raw) else { return nil }
            return TrackRoute(raw: raw)
        }
    }

}
