// swift-tools-version:5.9
//
// PiccoloRTC: Signal v2 + QUIC/TCP/WSS audio library for iOS.
//
//   .package(url: "https://github.com/GetStream/PiccoloRTC.git", branch: "main")
//   .product(name: "PiccoloRTC", package: "PiccoloRTC")
import PackageDescription

let package = Package(
    name: "PiccoloRTC",
    platforms: [.iOS(.v15)],
    products: [
        .library(name: "PiccoloRTC", targets: ["PiccoloRTC"]),
    ],
    targets: [
        .binaryTarget(name: "QuicAudioSignalCore", path: "ios/QuicAudioSignalCore.xcframework"),
        .binaryTarget(name: "PiccoloOpusCore", path: "ios/PiccoloOpusCore.xcframework"),
        .target(
            name: "PiccoloTransportBridge",
            path: "ios/PiccoloTransportBridge",
            publicHeadersPath: "include",
            linkerSettings: [
                .linkedFramework("Network"),
                .linkedFramework("Security"),
            ]
        ),
        .target(
            name: "PiccoloRTC",
            dependencies: ["QuicAudioSignalCore", "PiccoloOpusCore", "PiccoloTransportBridge"],
            path: "ios/PiccoloRTC",
            linkerSettings: [
                .linkedFramework("Network"),
                .linkedFramework("AVFoundation"),
                .linkedFramework("Security"),
            ]
        ),
        .testTarget(
            name: "PiccoloRTCTests",
            dependencies: ["PiccoloRTC"],
            path: "ios/PiccoloRTCTests"
        ),
    ]
)
