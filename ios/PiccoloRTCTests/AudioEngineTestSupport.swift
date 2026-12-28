import Foundation
@testable import PiccoloRTC

extension PiccoloAudioController {
    var localSSRC: UInt32 { withLock { _localSSRC } }
    var localRTXSSRC: UInt32 { withLock { _localRTXSSRC } }
    var isRunning: Bool { withLock { _isRunning } }
    var lifecycleEpoch: UInt64 { withLock { _lifecycleEpoch } }
}
