import Foundation
import PiccoloTransportBridge
@testable import PiccoloRTC

extension AudioEngine.FloatRing {
    func available() -> Int { PiccoloFloatRingAvailable(raw) }
}

extension PiccoloAudioController {
    var localSSRC: UInt32 { withLock { _localSSRC } }
    var localRTXSSRC: UInt32 { withLock { _localRTXSSRC } }
    var isRunning: Bool { withLock { _isRunning } }
    var lifecycleEpoch: UInt64 { withLock { _lifecycleEpoch } }
}
