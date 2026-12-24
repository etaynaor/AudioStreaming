// swift-tools-version: 5.9
import PackageDescription
import Foundation

// STARTBENCH_REV picks the player revision, so the same program times both.
let package = Package(
    name: "startbench",
    platforms: [.macOS(.v13)],
    dependencies: [.package(url: "https://github.com/etaynaor/AudioStreaming.git",
                            revision: ProcessInfo.processInfo.environment["STARTBENCH_REV"]!)],
    targets: [.executableTarget(name: "startbench", dependencies: ["AudioStreaming"])]
)
