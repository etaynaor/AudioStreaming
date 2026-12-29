// swift-tools-version: 5.9
import PackageDescription
import Foundation

// BENCH_REV picks the player revision, so the same program measures both.
let package = Package(
    name: "handoverbench",
    platforms: [.macOS(.v13)],
    dependencies: [.package(url: "https://github.com/etaynaor/AudioStreaming.git",
                            revision: ProcessInfo.processInfo.environment["BENCH_REV"]!)],
    targets: [.executableTarget(name: "handoverbench", dependencies: ["AudioStreaming"])]
)
