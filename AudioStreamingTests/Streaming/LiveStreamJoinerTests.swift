@testable import AudioStreaming
import XCTest

final class LiveStreamJoinerTests: XCTestCase {
    private let station: Data = {
        var value: UInt32 = 1
        return Data((0 ..< 200_000).map { _ in
            value = value &* 1_664_525 &+ 1_013_904_223
            return UInt8(truncatingIfNeeded: value >> 24)
        })
    }()

    /// Feeds `audio` in pieces, as the network would.
    private func feed(_ joiner: LiveStreamJoiner, _ audio: Data, pieces: Int = 700) -> Data {
        var output = Data()
        var rest = audio
        while !rest.isEmpty {
            // A slice on purpose: its indices don't start at zero.
            output.append(joiner.process(rest.prefix(pieces)))
            rest = rest.dropFirst(pieces)
        }
        return output
    }

    func testRepeatedAudioIsDropped() {
        let joiner = LiveStreamJoiner()
        var joins: [Int?] = []
        joiner.onJoin = { joins.append($0) }
        var output = feed(joiner, station[0 ..< 90_000])
        joiner.connectionReplaced()
        output.append(feed(joiner, station[40_000 ..< 150_000]))
        // And once more, now over the seam.
        joiner.connectionReplaced()
        output.append(feed(joiner, station[80_000 ..< 200_000], pieces: 9000))

        XCTAssertEqual(output, station)
        XCTAssertEqual(joins, [50_000, 70_000])
    }

    func testAudioAfterAGapIsPassedOn() {
        let joiner = LiveStreamJoiner()
        var joins: [Int?] = []
        joiner.onJoin = { joins.append($0) }
        _ = feed(joiner, station[0 ..< 50_000])
        joiner.connectionReplaced()
        XCTAssertEqual(feed(joiner, station[60_000 ..< 90_000]), station[60_000 ..< 90_000])
        XCTAssertEqual(joins, [nil])
    }

    func testConnectionLostWhileDroppingIsStillJoined() {
        let joiner = LiveStreamJoiner()
        var output = feed(joiner, station[0 ..< 90_000])
        joiner.connectionReplaced()
        output.append(feed(joiner, station[40_000 ..< 60_000]))
        joiner.connectionReplaced()
        output.append(feed(joiner, station[50_000 ..< 120_000]))
        XCTAssertEqual(output, station[0 ..< 120_000])
    }

    /// A new connection that starts in a silent passage fits in many places until
    /// the music after it arrives.
    func testSilenceIsPlacedByWhatFollows() {
        var audio = station
        // Encoded silence: the same frame over and over.
        let frame = station.prefix(200)
        audio.replaceSubrange(50_000 ..< 56_000, with: (0 ..< 30).reduce(into: Data()) { all, _ in all.append(frame) })
        let joiner = LiveStreamJoiner(keptBytes: 400_000)
        var output = feed(joiner, audio[0 ..< 90_000])
        joiner.connectionReplaced()
        output.append(feed(joiner, audio[52_000 ..< 120_000]))
        XCTAssertEqual(output.count, 120_000)
        XCTAssertEqual(output, audio[0 ..< 120_000])
    }

    func testEndlessSilenceIsNotHeldBack() {
        let joiner = LiveStreamJoiner()
        _ = feed(joiner, Data(count: 50_000))
        joiner.connectionReplaced()
        XCTAssertEqual(feed(joiner, Data(count: 50_000)).count, 50_000)
    }

    func testOnlyTheRecentPastIsKept() {
        let joiner = LiveStreamJoiner(keptBytes: 20_000)
        var output = feed(joiner, station[0 ..< 150_000])
        joiner.connectionReplaced()
        output.append(feed(joiner, station[140_000 ..< 200_000]))
        XCTAssertEqual(output, station)
    }
}
