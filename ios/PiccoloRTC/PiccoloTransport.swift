import Foundation
import Network
import Security
import PiccoloTransportBridge
import QuicAudioSignalCore

/// Network.framework transport manager confined strictly to `engineQueue`.
/// TLS certificate evaluation runs asynchronously on a dedicated concurrent queue
/// via `PiccoloTLSVerifyContext` (zero `dlsym`, zero `unsafeBitCast`, identical
/// Objective-C block object pointer shared between `NWConnectionGroup` and stream 0).
final class PiccoloTransportManager: @unchecked Sendable {
    private static let alpn = "stream-sfu-v2"
    private static let datagramTimeout: DispatchTimeInterval = .seconds(5)
    private static let shutdownTimeout: DispatchTimeInterval = .milliseconds(500)
    private static let maxPendingMediaWrites = 64
    static let maxPendingSignalBytes = 512 * 1024
    private static let maxConsecutiveSignals = 4
    /// Maximum tunneled media payload size (excluding the 1-byte flow ID prefix),
    /// matching `media-signal`'s `MAX_TUNNEL_MEDIA_FRAME`.
    static let maxTunneledMediaFrame = 1400
    static let maxUniStreamBytes = 256 * 1024 + 128
    static let maxIncomingUniStreams = 16
    private static let uniStreamTimeout: DispatchTimeInterval = .seconds(10)

    private let queue: DispatchQueue
    private let verifyQueue = DispatchQueue(
        label: "io.getstream.piccolo.tlsverify",
        qos: .userInitiated,
        attributes: .concurrent
    )
    private let pinnedAnchor: SecCertificate?

    var onConnected: ((UInt32) -> Void)?
    var onClosed: ((UInt32, CloseCode) -> Void)?
    var onStreamBytes: ((UInt32, Data) -> Void)?
    var onUniFrame: ((UInt32, Data) -> Void)?
    var onWSMessage: ((UInt32, Data) -> Void)?
    var onDatagram: ((UInt32, Data) -> Void)?
    var onDatagramError: ((UInt32, PiccoloError) -> Void)?
    /// Default path: availability, interface names and known IP addresses.
    var onPath: ((Bool, String, String?) -> Void)?
    /// Whether the OS can currently move data on a link.
    var onViability: ((UInt32, Bool) -> Void)?
    var onBetterPath: (() -> Void)?

    final class LinkHandle: @unchecked Sendable {
        let id: UInt32
        let transport: TransportKind
        var host: String = ""
        var group: NWConnectionGroup?
        var connection: NWConnection?
        var datagramConnection: NWConnection?
        var verifyContext: PiccoloTLSVerifyContext?
        var uniStreams: [ObjectIdentifier: (NWConnection, DispatchWorkItem, ((Error?) -> Void)?)] = [:]
        /// Keys of peer-initiated streams in `uniStreams`; only these count against the advertised inbound cap.
        var inboundUniStreams: Set<ObjectIdentifier> = []
        var usableDatagramSize: Int = 0
        var pendingMediaWrites: Int = 0
        var pendingSignalBytes: Int = 0
        var consecutiveSignals: Int = 0
        var signalQueue: [Data] = []
        var signalHead: Int = 0
        var mediaQueue: [Data] = []
        var mediaHead: Int = 0
        var sendInFlight = false
        var datagramWaitingTimer: DispatchWorkItem?
        var streamReady = false
        var datagramResolved = false
        var datagramReceiving = false
        var connected = false
        var closed = false

        init(id: UInt32, transport: TransportKind) {
            self.id = id
            self.transport = transport
        }
    }

    var links: [UInt32: LinkHandle] = [:]
    private var monitor: NWPathMonitor?

    init(queue: DispatchQueue, pinnedAnchor: SecCertificate?) {
        self.queue = queue
        self.pinnedAnchor = pinnedAnchor
    }

    func transportKind(for linkID: UInt32) -> TransportKind? {
        links[linkID]?.transport
    }

    func usableDatagramSize(for linkID: UInt32) -> Int {
        guard let link = links[linkID], !link.closed else { return 0 }
        switch link.transport {
        case .quic:
            return link.usableDatagramSize
        case .tcp, .ws:
            return (link.connected && link.connection != nil) ? Self.maxTunneledMediaFrame : 0
        }
    }

    static var supportsQUICDatagrams: Bool {
        if #available(iOS 16.0, macOS 13.0, *) {
            return true
        }
        return false
    }

    private func refreshQUICDatagramSize(link: LinkHandle) {
        guard #available(iOS 16.0, macOS 13.0, *),
              link.transport == .quic,
              let qMeta = link.datagramConnection?.metadata(definition: NWProtocolQUIC.definition) as? NWProtocolQUIC.Metadata else {
            return
        }
        let live = max(0, qMeta.usableDatagramFrameSize)
        if live > 0 {
            link.usableDatagramSize = live
        }
    }

    func isMediaQueueFull(linkID: UInt32) -> Bool {
        guard let link = links[linkID], !link.closed else { return false }
        return link.pendingMediaWrites >= Self.maxPendingMediaWrites
    }

    /// Forward every path update as is; the core decides what is a change.
    func startPathMonitor() {
        guard monitor == nil else { return }
        let m = NWPathMonitor()
        monitor = m
        m.pathUpdateHandler = { [weak self, weak m] path in
            guard let self, let m, self.monitor === m else { return }
            guard path.status == .satisfied else {
                self.onPath?(false, "", nil)
                return
            }
            let interfaces = path.availableInterfaces
                .filter { path.usesInterfaceType($0.type) }
                .map(\.name)
                .sorted()
            self.onPath?(true, interfaces.joined(separator: ","), Self.addresses(for: interfaces))
        }
        m.start(queue: queue)
    }

    private static func addresses(for interfaces: [String]) -> String? {
        var head: UnsafeMutablePointer<ifaddrs>?
        guard getifaddrs(&head) == 0, let head else { return nil }
        defer { freeifaddrs(head) }
        var addresses = [String]()
        var host = [CChar](repeating: 0, count: Int(NI_MAXHOST))
        var cursor: UnsafeMutablePointer<ifaddrs>? = head
        while let entry = cursor?.pointee {
            cursor = entry.ifa_next
            guard let addr = entry.ifa_addr,
                  let ifaName = entry.ifa_name,
                  addr.pointee.sa_family == AF_INET || addr.pointee.sa_family == AF_INET6,
                  interfaces.contains(String(cString: ifaName)) else { continue }
            guard getnameinfo(addr, socklen_t(addr.pointee.sa_len), &host, socklen_t(NI_MAXHOST),
                              nil, 0, NI_NUMERICHOST) == 0 else { continue }
            addresses.append(String(cString: host))
        }
        return addresses.sorted().joined(separator: ",")
    }

    func stopPathMonitor() {
        monitor?.cancel()
        monitor = nil
    }

    func stopAll() {
        stopPathMonitor()
        onConnected = nil
        onClosed = nil
        onStreamBytes = nil
        onUniFrame = nil
        onWSMessage = nil
        onDatagram = nil
        onDatagramError = nil
        onPath = nil
        onViability = nil
        onBetterPath = nil
        let existing = Array(links.values)
        links.removeAll()
        for link in existing {
            shutdown(link)
        }
    }

    func dial(linkID: UInt32, urlString: String, transport: TransportKind) {
        if let prev = links.removeValue(forKey: linkID) {
            shutdown(prev)
        }
        let link = LinkHandle(id: linkID, transport: transport)
        links[linkID] = link

        switch transport {
        case .quic:
            guard #available(iOS 16.0, macOS 13.0, *) else {
                queue.async { [weak self, weak link] in
                    guard let self, let link, self.links[link.id] === link, !link.closed else { return }
                    self.notifyClosed(link.id, code: .invalid)
                }
                return
            }
            guard let (host, port) = parseHostPort(urlString) else {
                notifyClosed(linkID, code: .invalid)
                return
            }
            dialQUIC(link, host: host, port: port)
        case .tcp:
            guard let (host, port) = parseHostPort(urlString) else {
                notifyClosed(linkID, code: .invalid)
                return
            }
            dialTCP(link, host: host, port: port)
        case .ws:
            guard let url = URL(string: urlString) else {
                notifyClosed(linkID, code: .invalid)
                return
            }
            dialWS(link, url: url)
        }
    }

    static func reliableEventWireBytes(nameBytes: Int, dataBytes: Int, transport: TransportKind) -> Int {
        let rawLen = 2 + nameBytes + dataBytes
        if dataBytes <= 4096 {
            return transport == .tcp ? (varintByteCount(rawLen) + rawLen) : rawLen
        }
        let chunkSize = 4096
        let fullChunks = rawLen / chunkSize
        let remainder = rawLen % chunkSize
        let fragHeader = 7 // [0x30][u32 msg_id][u8 chunk_idx][u8 flags]
        var total = 0
        if fullChunks > 0 {
            let chunkFrameLen = chunkSize + fragHeader
            let perChunk = transport == .tcp ? (varintByteCount(chunkFrameLen) + chunkFrameLen) : chunkFrameLen
            total += fullChunks * perChunk
        }
        if remainder > 0 {
            let chunkFrameLen = remainder + fragHeader
            total += transport == .tcp ? (varintByteCount(chunkFrameLen) + chunkFrameLen) : chunkFrameLen
        }
        return total
    }

    private static func varintByteCount(_ value: Int) -> Int {
        var n = UInt64(max(0, value))
        var count = 1
        while n >= 0x80 {
            n >>= 7
            count += 1
        }
        return count
    }

    func canQueueSignal(linkID: UInt32, bytes: Int) -> Bool {
        guard let link = links[linkID], !link.closed else { return true }
        guard link.transport == .tcp || link.transport == .ws else { return true }
        return bytes <= Self.maxPendingSignalBytes
            && link.pendingSignalBytes <= Self.maxPendingSignalBytes - bytes
    }

    @discardableResult
    func sendStream(linkID: UInt32, data: Data) -> SendResult {
        guard let link = links[linkID], let conn = link.connection, !link.closed else {
            if let link = links[linkID], Self.isTunneledMediaFrame(data, transport: link.transport) {
                return .dropped(.mediaUnavailable(transport: link.transport))
            }
            return .accepted
        }
        if Self.isTunneledMediaFrame(data, transport: link.transport) {
            return sendTunneledMedia(link: link, data: data)
        }
        if link.transport == .quic {
            let ctx = NWConnection.ContentContext(identifier: "sig", priority: 1.0, isFinal: false)
            conn.send(content: data, contentContext: ctx, isComplete: true, completion: .contentProcessed { [weak self, weak link] error in
                guard let self, let link, error != nil else { return }
                guard self.links[link.id] === link, !link.closed else { return }
                self.notifyClosed(link.id, code: .unavailable)
            })
            return .accepted
        }
        guard data.count <= Self.maxPendingSignalBytes,
              link.pendingSignalBytes <= Self.maxPendingSignalBytes - data.count else {
            notifyClosed(link.id, code: .unavailable)
            return .dropped(.transportFailed("signal queue full"))
        }
        link.pendingSignalBytes += data.count
        link.signalQueue.append(data)
        pumpSend(link: link)
        return .accepted
    }

    private func sendTunneledMedia(link: LinkHandle, data: Data) -> SendResult {
        guard link.pendingMediaWrites < Self.maxPendingMediaWrites else {
            return .dropped(.transportFailed("media queue full"))
        }
        link.pendingMediaWrites += 1
        link.mediaQueue.append(data)
        pumpSend(link: link)
        return .accepted
    }

    private func pumpSend(link: LinkHandle) {
        guard !link.closed, !link.sendInFlight, let conn = link.connection else { return }
        let hasSignal = link.signalHead < link.signalQueue.count
        let hasMedia = link.mediaHead < link.mediaQueue.count
        let isMedia: Bool
        if hasSignal && hasMedia {
            isMedia = link.consecutiveSignals >= Self.maxConsecutiveSignals
        } else if hasMedia {
            isMedia = true
        } else if hasSignal {
            isMedia = false
        } else {
            return
        }
        let payload: Data
        if !isMedia {
            let idx = link.signalHead
            payload = link.signalQueue[idx]
            link.signalQueue[idx] = Data()
            link.signalHead = idx + 1
            if link.signalHead == link.signalQueue.count {
                link.signalQueue.removeAll(keepingCapacity: true)
                link.signalHead = 0
            } else if link.signalHead >= 64 && link.signalHead * 2 >= link.signalQueue.count {
                link.signalQueue.removeFirst(link.signalHead)
                link.signalHead = 0
            }
            link.consecutiveSignals += 1
        } else {
            let idx = link.mediaHead
            payload = link.mediaQueue[idx]
            link.mediaQueue[idx] = Data()
            link.mediaHead = idx + 1
            if link.mediaHead == link.mediaQueue.count {
                link.mediaQueue.removeAll(keepingCapacity: true)
                link.mediaHead = 0
            } else if link.mediaHead >= 64 && link.mediaHead * 2 >= link.mediaQueue.count {
                link.mediaQueue.removeFirst(link.mediaHead)
                link.mediaHead = 0
            }
            link.consecutiveSignals = 0
        }
        let payloadBytes = payload.count
        link.sendInFlight = true
        let isWS = link.transport == .ws
        let meta: [NWProtocolMetadata] = isWS ? [NWProtocolWebSocket.Metadata(opcode: .binary)] : []
        let ctx = NWConnection.ContentContext(
            identifier: isMedia ? "media" : "sig",
            priority: isMedia ? 0.25 : 1.0,
            isFinal: false,
            metadata: meta
        )
        conn.send(content: payload, contentContext: ctx, isComplete: true, completion: .contentProcessed { [weak self, weak link] error in
            guard let link else { return }
            link.sendInFlight = false
            if isMedia {
                link.pendingMediaWrites = max(0, link.pendingMediaWrites - 1)
            } else {
                link.pendingSignalBytes = max(0, link.pendingSignalBytes - payloadBytes)
            }
            guard let self else { return }
            if error != nil {
                guard self.links[link.id] === link, !link.closed else { return }
                self.notifyClosed(link.id, code: .unavailable)
                return
            }
            guard self.links[link.id] === link, !link.closed else { return }
            self.pumpSend(link: link)
        })
    }

    func sendDatagram(linkID: UInt32, data: Data) -> SendResult {
        guard let link = links[linkID], !link.closed else {
            return .dropped(.mediaUnavailable(transport: links[linkID]?.transport))
        }
        let maxSize = usableDatagramSize(for: linkID)
        guard maxSize > 0 else {
            return .dropped(.mediaUnavailable(transport: link.transport))
        }
        let allowedSize = link.transport == .quic ? maxSize : (maxSize + 1)
        if data.count > allowedSize {
            return .dropped(.datagramTooLarge(size: data.count, max: allowedSize))
        }
        switch link.transport {
        case .quic:
            guard let dgram = link.datagramConnection else {
                return .dropped(.mediaUnavailable(transport: .quic))
            }
            guard link.pendingMediaWrites < Self.maxPendingMediaWrites else {
                return .dropped(.transportFailed("media queue full"))
            }
            link.pendingMediaWrites += 1
            dgram.send(content: data, contentContext: .defaultMessage, isComplete: true, completion: .contentProcessed { [weak self, weak link] error in
                guard let link else { return }
                link.pendingMediaWrites = max(0, link.pendingMediaWrites - 1)
                guard let self, let error else { return }
                guard self.links[link.id] === link, !link.closed else { return }
                self.refreshQUICDatagramSize(link: link)
                self.onDatagramError?(link.id, .transportFailed(error.localizedDescription))
            })
            return .accepted
        case .tcp:
            guard link.connection != nil, link.connected else {
                return .dropped(.mediaUnavailable(transport: .tcp))
            }
            return sendTunneledMedia(link: link, data: Self.encodeVarintPrefixed(data))
        case .ws:
            guard link.connection != nil, link.connected else {
                return .dropped(.mediaUnavailable(transport: .ws))
            }
            return sendTunneledMedia(link: link, data: data)
        }
    }

    func sendUniStream(linkID: UInt32, data: Data, completion: ((Error?) -> Void)? = nil) {
        guard let link = links[linkID],
              let group = link.group,
              let verifyContext = link.verifyContext,
              !link.closed,
              link.transport == .quic,
              !data.isEmpty,
              data.count <= Self.maxUniStreamBytes,
              link.uniStreams.count - link.inboundUniStreams.count < Self.maxIncomingUniStreams else {
            completion?(PiccoloError.transportFailed("uni-stream unavailable"))
            return
        }
        let uniOpts = NWProtocolQUIC.Options(alpn: [Self.alpn])
        uniOpts.direction = .unidirectional
        uniOpts.idleTimeout = 15_000
        let sec = uniOpts.securityProtocolOptions
        sec_protocol_options_set_min_tls_protocol_version(sec, .TLSv13)
        sec_protocol_options_set_tls_server_name(sec, link.host)
        verifyContext.apply(toSecurityOptions: sec)
        guard let uni = group.extract(using: uniOpts) else {
            completion?(PiccoloError.transportFailed("uni-stream extract failed"))
            return
        }
        let key = ObjectIdentifier(uni)
        let timer = DispatchWorkItem { [weak self, weak link] in
            guard let self, let link else { return }
            self.finishUniStream(link: link, key: key, error: PiccoloError.transportFailed("uni-stream timed out"))
        }
        link.uniStreams[key] = (uni, timer, completion)
        queue.asyncAfter(deadline: .now() + Self.uniStreamTimeout, execute: timer)
        uni.stateUpdateHandler = { [weak self, weak link] state in
            guard let self, let link else { return }
            switch state {
            case let .failed(err):
                self.finishUniStream(link: link, key: key, error: PiccoloError.transportFailed(err.localizedDescription))
            case .cancelled:
                self.finishUniStream(link: link, key: key, error: PiccoloError.transportFailed("uni-stream cancelled"))
            default:
                break
            }
        }
        uni.start(queue: queue)
        let ctx = NWConnection.ContentContext(identifier: "uni-event", priority: 0.5, isFinal: true)
        uni.send(content: data, contentContext: ctx, isComplete: true, completion: .contentProcessed { [weak self, weak link] error in
            guard let self, let link else { return }
            let mapped = error.map { PiccoloError.transportFailed($0.localizedDescription) }
            self.finishUniStream(link: link, key: key, error: mapped, cancel: mapped != nil)
        })
    }

    private func acceptInboundUniStream(link: LinkHandle, conn: NWConnection) {
        guard links[link.id] === link,
              !link.closed,
              link.inboundUniStreams.count < Self.maxIncomingUniStreams else {
            conn.cancel()
            return
        }
        let key = ObjectIdentifier(conn)
        let timer = DispatchWorkItem { [weak self, weak link] in
            guard let self, let link else { return }
            self.finishUniStream(link: link, key: key)
        }
        link.uniStreams[key] = (conn, timer, nil)
        link.inboundUniStreams.insert(key)
        queue.asyncAfter(deadline: .now() + Self.uniStreamTimeout, execute: timer)
        conn.stateUpdateHandler = { [weak self, weak link] state in
            guard let self, let link else { return }
            switch state {
            case .failed, .cancelled:
                self.finishUniStream(link: link, key: key)
            default:
                break
            }
        }
        conn.start(queue: queue)
        receiveUniStream(link: link, conn: conn, key: key, buffer: Data())
    }

    private func receiveUniStream(link: LinkHandle, conn: NWConnection, key: ObjectIdentifier, buffer: Data) {
        conn.receive(minimumIncompleteLength: 1, maximumLength: 16_384) { [weak self, weak link, weak conn] data, _, isComplete, error in
            guard let self, let link, let conn, self.links[link.id] === link, !link.closed else { return }
            guard link.uniStreams[key] != nil else { return }
            var acc = buffer
            if let data, !data.isEmpty {
                if acc.count + data.count > Self.maxUniStreamBytes {
                    self.finishUniStream(link: link, key: key)
                    return
                }
                acc.append(data)
            }
            if error != nil {
                self.finishUniStream(link: link, key: key)
                return
            }
            if isComplete {
                self.finishUniStream(link: link, key: key)
                if !acc.isEmpty {
                    self.onUniFrame?(link.id, acc)
                }
                return
            }
            self.receiveUniStream(link: link, conn: conn, key: key, buffer: acc)
        }
    }

    private func finishUniStream(link: LinkHandle, key: ObjectIdentifier, error: Error? = nil, cancel: Bool = true) {
        guard let (conn, timer, completion) = link.uniStreams.removeValue(forKey: key) else { return }
        link.inboundUniStreams.remove(key)
        timer.cancel()
        conn.stateUpdateHandler = nil
        if cancel {
            conn.cancel()
        }
        completion?(error)
    }

    private static func tunneledFlowByte(_ data: Data, transport: TransportKind) -> UInt8? {
        guard !data.isEmpty else { return nil }
        switch transport {
        case .quic:
            return nil
        case .ws:
            let b = data[data.startIndex]
            return b < 0x08 ? b : nil
        case .tcp:
            var i = data.startIndex
            var len: UInt64 = 0
            var shift: UInt64 = 0
            var consumed = 0
            while i < data.endIndex && consumed < 10 {
                let b = data[i]
                if consumed == 9 && b > 1 { return nil }
                len |= UInt64(b & 0x7f) << shift
                i = data.index(after: i)
                consumed += 1
                if b < 0x80 {
                    if consumed > 1 && b == 0 { return nil }
                    guard len > 0, i < data.endIndex else { return nil }
                    let flow = data[i]
                    return flow < 0x08 ? flow : nil
                }
                shift += 7
            }
            return nil
        }
    }

    private static func isTunneledMediaFrame(_ data: Data, transport: TransportKind) -> Bool {
        tunneledFlowByte(data, transport: transport) != nil
    }

    private static func encodeVarintPrefixed(_ data: Data) -> Data {
        var n = UInt64(data.count)
        var out = Data(capacity: data.count + 10)
        while n >= 0x80 {
            out.append(UInt8((n & 0x7f) | 0x80))
            n >>= 7
        }
        out.append(UInt8(n))
        out.append(data)
        return out
    }

    func closeLink(linkID: UInt32) {
        guard let link = links.removeValue(forKey: linkID) else { return }
        shutdown(link)
    }

    // MARK: - Options

    private func makeVerifyContext(serverName: String) -> PiccoloTLSVerifyContext {
        PiccoloTLSVerifyContext(
            serverName: serverName,
            pinnedAnchor: pinnedAnchor,
            verifyQueue: verifyQueue
        )
    }

    private func makeTLSOptions(
        serverName: String,
        alpnToken: String?,
        verifyContext: PiccoloTLSVerifyContext
    ) -> NWProtocolTLS.Options {
        let tls = NWProtocolTLS.Options()
        let sec = tls.securityProtocolOptions
        sec_protocol_options_set_min_tls_protocol_version(sec, .TLSv13)
        sec_protocol_options_set_tls_server_name(sec, serverName)
        if let alpnToken {
            alpnToken.withCString { PiccoloAddALPN(sec, $0) }
        }
        verifyContext.apply(toSecurityOptions: sec)
        return tls
    }

    @available(iOS 16.0, macOS 13.0, *)
    private func makeQUICOptions(
        serverName: String,
        isDatagram: Bool,
        verifyContext: PiccoloTLSVerifyContext
    ) -> NWProtocolQUIC.Options {
        let quic = NWProtocolQUIC.Options(alpn: [Self.alpn])
        quic.maxDatagramFrameSize = 1500
        quic.idleTimeout = 15_000
        quic.initialMaxStreamsUnidirectional = Self.maxIncomingUniStreams
        quic.initialMaxStreamDataUnidirectional = Self.maxUniStreamBytes
        if isDatagram {
            quic.isDatagram = true
        } else {
            quic.direction = .bidirectional
        }
        let sec = quic.securityProtocolOptions
        sec_protocol_options_set_min_tls_protocol_version(sec, .TLSv13)
        sec_protocol_options_set_tls_server_name(sec, serverName)
        // Exact same Objective-C verify block pointer shared across group + extracted stream 0.
        verifyContext.apply(toSecurityOptions: sec)
        return quic
    }

    private func verifyNegotiatedALPN(on conn: NWConnection, expected: String) -> Bool {
        guard let tlsMeta = conn.metadata(definition: NWProtocolTLS.definition) as? NWProtocolTLS.Metadata else {
            return false
        }
        return expected.withCString {
            PiccoloALPNMatches(tlsMeta.securityProtocolMetadata, $0)
        }
    }

    // MARK: - Transports

    @available(iOS 16.0, macOS 13.0, *)
    private func dialQUIC(_ link: LinkHandle, host: String, port: NWEndpoint.Port) {
        let verifyContext = makeVerifyContext(serverName: host)
        link.host = host
        link.verifyContext = verifyContext

        let groupOpts = makeQUICOptions(serverName: host, isDatagram: true, verifyContext: verifyContext)
        let params = NWParameters(quic: groupOpts)
        let descriptor = NWMultiplexGroup(to: .hostPort(host: NWEndpoint.Host(host), port: port))
        let group = NWConnectionGroup(with: descriptor, using: params)
        link.group = group

        group.newConnectionHandler = { [weak self, weak link] conn in
            guard let self, let link else {
                conn.cancel()
                return
            }
            self.acceptInboundUniStream(link: link, conn: conn)
        }

        // Network.framework delivers inbound datagrams to the group, not to the extracted
        // datagram flow, which is kept for sending and still read in case an OS routes there.
        group.setReceiveHandler(maximumMessageSize: 1500, rejectOversizedMessages: true) { [weak self, weak link] _, content, _ in
            guard let self, let link, self.links[link.id] === link, !link.closed else { return }
            if let content, !content.isEmpty {
                self.onDatagram?(link.id, content)
            }
        }

        group.stateUpdateHandler = { [weak self, weak link] state in
            guard let self, let link, self.links[link.id] === link, !link.closed else { return }
            switch state {
            case .ready:
                self.onViability?(link.id, true)
                guard link.connection == nil, let verifyContext = link.verifyContext else { return }
                let streamOpts = self.makeQUICOptions(serverName: host, isDatagram: false, verifyContext: verifyContext)
                guard let stream = group.extract(using: streamOpts) else {
                    self.notifyClosed(link.id, code: .unavailable)
                    return
                }
                link.connection = stream
                self.attachCommonObservers(link, conn: stream)

                let maybeNotifyConnected: @Sendable () -> Void = { [weak self, weak link, weak stream] in
                    guard let self, let link, let stream else { return }
                    guard self.links[link.id] === link, !link.closed else { return }
                    guard link.streamReady, link.datagramResolved, !link.connected else { return }
                    if link.transport == .quic {
                        self.refreshQUICDatagramSize(link: link)
                        if link.usableDatagramSize == 0 {
                            self.notifyClosed(link.id, code: .unavailable)
                            return
                        }
                    }
                    link.connected = true
                    self.onConnected?(link.id)
                    if self.links[link.id] === link, !link.closed {
                        self.receiveStream(link, conn: stream)
                    }
                }

                let dgramOpts = self.makeQUICOptions(serverName: host, isDatagram: true, verifyContext: verifyContext)
                if let dgramConn = group.extract(using: dgramOpts) {
                    link.datagramConnection = dgramConn
                    dgramConn.stateUpdateHandler = { [weak self, weak link, weak dgramConn] dState in
                        guard let self, let link, let dgramConn, self.links[link.id] === link, !link.closed else { return }
                        switch dState {
                        case .ready:
                            let usableSize: Int
                            if let qMeta = dgramConn.metadata(definition: NWProtocolQUIC.definition) as? NWProtocolQUIC.Metadata {
                                qMeta.keepAlive = .seconds(5)
                                usableSize = max(0, qMeta.usableDatagramFrameSize)
                            } else {
                                usableSize = 0
                            }
                            guard self.resolvePreConnectionDatagram(link: link, usableSize: usableSize) else {
                                return
                            }
                            if !link.datagramReceiving {
                                link.datagramReceiving = true
                                self.receiveDatagram(link, conn: dgramConn)
                            }
                            maybeNotifyConnected()
                        case .failed, .cancelled:
                            link.datagramWaitingTimer?.cancel()
                            link.datagramWaitingTimer = nil
                            let cancelDgram: Bool
                            if case .failed = dState { cancelDgram = true } else { cancelDgram = false }
                            let wasConnected = self.handleDatagramTerminal(link: link, conn: dgramConn, cancel: cancelDgram)
                            if !wasConnected {
                                self.notifyClosed(link.id, code: .unavailable)
                            }
                        default:
                            break
                        }
                    }
                    dgramConn.start(queue: self.queue)
                    let dgramTimer = DispatchWorkItem { [weak self, weak link, weak dgramConn] in
                        guard let self, let link, self.links[link.id] === link, !link.closed, !link.datagramResolved else { return }
                        link.datagramWaitingTimer = nil
                        if let dgramConn, link.datagramConnection === dgramConn {
                            dgramConn.stateUpdateHandler = nil
                            dgramConn.cancel()
                            link.datagramConnection = nil
                        }
                        _ = self.resolvePreConnectionDatagram(link: link, usableSize: 0)
                    }
                    link.datagramWaitingTimer = dgramTimer
                    self.queue.asyncAfter(deadline: .now() + Self.datagramTimeout, execute: dgramTimer)
                } else {
                    _ = self.resolvePreConnectionDatagram(link: link, usableSize: 0)
                    return
                }

                stream.stateUpdateHandler = { [weak self, weak link] sState in
                    guard let self, let link, self.links[link.id] === link, !link.closed else { return }
                    switch sState {
                    case .ready:
                        self.onViability?(link.id, true)
                        link.streamReady = true
                        maybeNotifyConnected()
                    case .waiting:
                        self.onViability?(link.id, false)
                    case .failed, .cancelled:
                        self.notifyClosed(link.id, code: .unavailable)
                    default:
                        break
                    }
                }
                stream.start(queue: self.queue)
            case .waiting:
                self.onViability?(link.id, false)
            case .failed, .cancelled:
                self.notifyClosed(link.id, code: .unavailable)
            default:
                break
            }
        }
        group.start(queue: queue)
    }

    /// Keepalive finds a peer that vanished without a FIN, as QUIC does by itself.
    /// Same timings as `detect_dead_peer` in `media-signal`.
    static func tcpOptions() -> NWProtocolTCP.Options {
        let opts = NWProtocolTCP.Options()
        opts.noDelay = true
        opts.enableKeepalive = true
        opts.keepaliveIdle = 5
        opts.keepaliveInterval = 5
        opts.keepaliveCount = 2
        opts.connectionDropTime = 15
        return opts
    }

    private func dialTCP(_ link: LinkHandle, host: String, port: NWEndpoint.Port) {
        let verifyContext = makeVerifyContext(serverName: host)
        link.verifyContext = verifyContext
        let tls = makeTLSOptions(serverName: host, alpnToken: Self.alpn, verifyContext: verifyContext)
        let tcpOpts = Self.tcpOptions()
        let params = NWParameters(tls: tls, tcp: tcpOpts)
        let conn = NWConnection(host: NWEndpoint.Host(host), port: port, using: params)
        link.connection = conn
        attachCommonObservers(link, conn: conn)
        conn.stateUpdateHandler = { [weak self, weak link, weak conn] state in
            guard let self, let link, let conn, self.links[link.id] === link, !link.closed else { return }
            switch state {
            case .ready:
                self.onViability?(link.id, true)
                guard self.verifyNegotiatedALPN(on: conn, expected: Self.alpn) else {
                    self.notifyClosed(link.id, code: .invalid)
                    return
                }
                if !link.connected {
                    link.connected = true
                    self.onConnected?(link.id)
                    if self.links[link.id] === link, !link.closed {
                        self.receiveStream(link, conn: conn)
                    }
                }
            case .waiting:
                self.onViability?(link.id, false)
            case .failed, .cancelled:
                self.notifyClosed(link.id, code: .unavailable)
            default:
                break
            }
        }
        conn.start(queue: queue)
    }

    private func dialWS(_ link: LinkHandle, url: URL) {
        let isTLS = url.scheme?.lowercased() == "wss"
        let host = url.host ?? ""
        let tls: NWProtocolTLS.Options?
        if isTLS {
            let verifyContext = makeVerifyContext(serverName: host)
            link.verifyContext = verifyContext
            tls = makeTLSOptions(serverName: host, alpnToken: "http/1.1", verifyContext: verifyContext)
        } else {
            tls = nil
        }
        let tcpOpts = Self.tcpOptions()
        let params = NWParameters(tls: tls, tcp: tcpOpts)
        let ws = NWProtocolWebSocket.Options(.version13)
        ws.autoReplyPing = true
        ws.maximumMessageSize = 65_536
        params.defaultProtocolStack.applicationProtocols.insert(ws, at: 0)
        let conn = NWConnection(to: .url(url), using: params)
        link.connection = conn
        attachCommonObservers(link, conn: conn)
        conn.stateUpdateHandler = { [weak self, weak link, weak conn] state in
            guard let self, let link, let conn, self.links[link.id] === link, !link.closed else { return }
            switch state {
            case .ready:
                self.onViability?(link.id, true)
                if !link.connected {
                    link.connected = true
                    self.onConnected?(link.id)
                    if self.links[link.id] === link, !link.closed {
                        self.receiveWS(link, conn: conn)
                    }
                }
            case .waiting:
                self.onViability?(link.id, false)
            case .failed, .cancelled:
                self.notifyClosed(link.id, code: .unavailable)
            default:
                break
            }
        }
        conn.start(queue: queue)
    }

    private func attachCommonObservers(_ link: LinkHandle, conn: NWConnection) {
        conn.viabilityUpdateHandler = { [weak self, weak link] viable in
            guard let self, let link, self.links[link.id] === link, !link.closed else { return }
            self.onViability?(link.id, viable)
        }
        conn.betterPathUpdateHandler = { [weak self, weak link] better in
            guard let self, let link, better, self.links[link.id] === link, !link.closed else { return }
            self.onBetterPath?()
        }
    }

    private func receiveStream(_ link: LinkHandle, conn: NWConnection) {
        conn.receive(minimumIncompleteLength: 1, maximumLength: 16_384) { [weak self, weak link, weak conn] data, _, isComplete, error in
            guard let self, let link, let conn, self.links[link.id] === link, !link.closed else { return }
            if let data, !data.isEmpty {
                self.onStreamBytes?(link.id, data)
            }
            guard self.links[link.id] === link, !link.closed else { return }
            if isComplete || error != nil {
                self.notifyClosed(link.id, code: .unavailable)
                return
            }
            self.receiveStream(link, conn: conn)
        }
    }

    private func receiveWS(_ link: LinkHandle, conn: NWConnection) {
        conn.receiveMessage { [weak self, weak link, weak conn] data, context, isComplete, error in
            guard let self, let link, let conn, self.links[link.id] === link, !link.closed else { return }
            if error != nil {
                self.notifyClosed(link.id, code: .unavailable)
                return
            }
            guard let meta = context?.protocolMetadata(definition: NWProtocolWebSocket.definition) as? NWProtocolWebSocket.Metadata else {
                if isComplete {
                    self.notifyClosed(link.id, code: .unavailable)
                    return
                }
                self.receiveWS(link, conn: conn)
                return
            }
            if meta.opcode == .close {
                self.notifyClosed(link.id, code: .unavailable)
                return
            }
            if meta.opcode == .binary, let data, !data.isEmpty {
                self.onWSMessage?(link.id, data)
            }
            guard self.links[link.id] === link, !link.closed else { return }
            self.receiveWS(link, conn: conn)
        }
    }

    private func receiveDatagram(_ link: LinkHandle, conn: NWConnection) {
        conn.receiveMessage { [weak self, weak link, weak conn] content, _, _, error in
            guard let self, let link, let conn else { return }
            guard self.links[link.id] === link, !link.closed, link.datagramConnection === conn else { return }
            if let data = content, !data.isEmpty {
                self.onDatagram?(link.id, data)
            }
            if error != nil {
                _ = self.handleDatagramTerminal(link: link, conn: conn, cancel: true)
                return
            }
            guard self.links[link.id] === link, !link.closed, link.datagramConnection === conn else { return }
            self.receiveDatagram(link, conn: conn)
        }
    }

    /// Records the negotiated QUIC datagram payload cap before connecting.
    /// Returns `false` and fails the link with `.unavailable` when datagrams are unusable.
    @discardableResult
    func resolvePreConnectionDatagram(link: LinkHandle, usableSize: Int) -> Bool {
        link.datagramWaitingTimer?.cancel()
        link.datagramWaitingTimer = nil
        link.usableDatagramSize = max(0, usableSize)
        link.datagramResolved = true
        guard link.usableDatagramSize > 0 else {
            notifyClosed(link.id, code: .unavailable)
            return false
        }
        return true
    }

    /// Handles terminal QUIC datagram failure or cancellation.
    /// Returns `true` when the link was already connected and closed for recovery.
    @discardableResult
    func handleDatagramTerminal(link: LinkHandle, conn: NWConnection, cancel: Bool) -> Bool {
        let wasConnected = link.connected
        link.datagramWaitingTimer?.cancel()
        link.datagramWaitingTimer = nil
        conn.stateUpdateHandler = nil
        if link.datagramConnection === conn {
            link.datagramConnection = nil
        }
        link.usableDatagramSize = 0
        link.datagramResolved = true
        if cancel {
            conn.cancel()
        }
        if wasConnected {
            notifyClosed(link.id, code: .unavailable)
        }
        return wasConnected
    }

    private func notifyClosed(_ linkID: UInt32, code: CloseCode) {
        guard let link = links.removeValue(forKey: linkID) else { return }
        shutdown(link)
        onClosed?(linkID, code)
    }

    private func shutdown(_ link: LinkHandle) {
        guard !link.closed else { return }
        link.closed = true
        link.datagramWaitingTimer?.cancel()
        link.datagramWaitingTimer = nil
        var pendingSignals: [Data] = []
        if link.mediaHead < link.mediaQueue.count {
            for frame in link.mediaQueue[link.mediaHead...] where Self.tunneledFlowByte(frame, transport: link.transport) == 0x02 {
                pendingSignals.append(frame)
            }
        }
        if link.signalHead < link.signalQueue.count {
            pendingSignals.append(contentsOf: link.signalQueue[link.signalHead...])
        }
        link.signalQueue.removeAll()
        link.signalHead = 0
        link.pendingSignalBytes = 0
        link.consecutiveSignals = 0
        link.mediaQueue.removeAll()
        link.mediaHead = 0

        let unis = Array(link.uniStreams.values)
        link.uniStreams.removeAll()
        link.inboundUniStreams.removeAll()
        for (uConn, uTimer, uCompletion) in unis {
            uTimer.cancel()
            uConn.stateUpdateHandler = nil
            uConn.cancel()
            uCompletion?(PiccoloError.closed)
        }

        let conn = link.connection
        let dgram = link.datagramConnection
        let group = link.group
        link.connection = nil
        link.datagramConnection = nil
        link.group = nil
        link.verifyContext = nil

        // Break handler ownership cycles explicitly before cancelling.
        // NWConnectionGroup forbids mutating handlers after start(); all group
        // closures capture [weak self, weak link] so cancel() tears down cleanly.
        conn?.stateUpdateHandler = nil
        conn?.viabilityUpdateHandler = nil
        conn?.betterPathUpdateHandler = nil
        dgram?.stateUpdateHandler = nil

        guard let conn else {
            dgram?.cancel()
            group?.cancel()
            return
        }

        if !link.connected {
            conn.cancel()
            dgram?.cancel()
            group?.cancel()
            return
        }

        let deadlineItem = DispatchWorkItem {
            conn.forceCancel()
            dgram?.cancel()
            group?.cancel()
        }
        queue.asyncAfter(deadline: .now() + Self.shutdownTimeout, execute: deadlineItem)

        // DispatchWorkItem.cancel() is thread-safe; wrap to satisfy Swift 6 strict Sendable checks.
        final class WorkCancelBox: @unchecked Sendable {
            private let item: DispatchWorkItem
            init(_ item: DispatchWorkItem) { self.item = item }
            func cancel() { item.cancel() }
        }
        let cancelBox = WorkCancelBox(deadlineItem)

        let finish: @Sendable (NWError?) -> Void = { _ in
            cancelBox.cancel()
            conn.cancel()
            dgram?.cancel()
            group?.cancel()
        }

        if !pendingSignals.isEmpty {
            let isWS = link.transport == .ws
            let meta: [NWProtocolMetadata] = isWS ? [NWProtocolWebSocket.Metadata(opcode: .binary)] : []
            let ctx = NWConnection.ContentContext(identifier: "sig", priority: 1.0, isFinal: false, metadata: meta)
            for frame in pendingSignals {
                conn.send(content: frame, contentContext: ctx, isComplete: true, completion: .contentProcessed { _ in })
            }
        }

        if link.transport == .ws {
            let meta = NWProtocolWebSocket.Metadata(opcode: .close)
            meta.closeCode = .protocolCode(.normalClosure)
            let ctx = NWConnection.ContentContext(identifier: "ws-close", isFinal: true, metadata: [meta])
            conn.send(content: nil, contentContext: ctx, isComplete: true, completion: .contentProcessed(finish))
        } else {
            // `.contentProcessed` only means Network.framework took the bytes, and cancelling a QUIC group
            // discards what it has not sent yet (e.g. LEAVE). Wait for the peer to close, up to the deadline.
            let isQUIC = link.transport == .quic
            conn.send(content: nil, contentContext: .finalMessage, isComplete: true, completion: .contentProcessed { error in
                if isQUIC, error == nil {
                    Self.drainUntilClosed(conn, then: finish)
                } else {
                    finish(error)
                }
            })
        }
    }

    private static func drainUntilClosed(_ conn: NWConnection, then finish: @escaping @Sendable (NWError?) -> Void) {
        conn.receive(minimumIncompleteLength: 1, maximumLength: 16_384) { _, _, isComplete, error in
            if isComplete || error != nil {
                finish(error)
            } else {
                drainUntilClosed(conn, then: finish)
            }
        }
    }

    private func parseHostPort(_ s: String) -> (String, NWEndpoint.Port)? {
        if s.hasPrefix("[") {
            guard let close = s.firstIndex(of: "]") else { return nil }
            let host = String(s[s.index(after: s.startIndex)..<close])
            let rest = s[s.index(after: close)...]
            guard !host.isEmpty, rest.hasPrefix(":"), let p = UInt16(rest.dropFirst()), let port = NWEndpoint.Port(rawValue: p) else {
                return nil
            }
            return (host, port)
        }
        guard let colon = s.lastIndex(of: ":") else { return nil }
        let host = String(s[..<colon])
        guard !host.isEmpty, let p = UInt16(s[s.index(after: colon)...]), let port = NWEndpoint.Port(rawValue: p) else {
            return nil
        }
        return (host, port)
    }
}
