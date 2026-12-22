// swift-tools-version:5.9
//
// PiccoloRTC: Signal v2 + QUIC/TCP/WSS audio library for iOS.
//
//   .package(url: "https://github.com/GetStream/PiccoloRTC.git", branch: "main")
//   .product(name: "QuicAudioSignal", package: "PiccoloRTC")
import PackageDescription

let package = Package(
    name: "PiccoloRTC",
    platforms: [.iOS(.v17)],
    products: [
        .library(name: "QuicAudioSignal", targets: ["QuicAudioSignal"]),
    ],
    targets: [
        .binaryTarget(name: "QuicAudioSignalCore", path: "ios/QuicAudioSignalCore.xcframework"),
        .binaryTarget(name: "PiccoloOpusCore", path: "ios/PiccoloOpusCore.xcframework"),
        .target(
            name: "QASignalTransportBridge",
            path: "ios/QASignalKitBridge",
            publicHeadersPath: "include",
            linkerSettings: [
                .linkedFramework("Network"),
                .linkedFramework("Security"),
            ]
        ),
        .target(
            name: "QuicAudioSignal",
            dependencies: ["QuicAudioSignalCore", "PiccoloOpusCore", "QASignalTransportBridge"],
            path: "ios/QASignalKit",
            linkerSettings: [
                .linkedFramework("Network"),
                .linkedFramework("AVFoundation"),
                .linkedFramework("Security"),
            ]
        ),
        .testTarget(
            name: "QASignalKitTests",
            dependencies: ["QuicAudioSignal"],
            path: "ios/QASignalKitTests"
        ),
    ]
)
