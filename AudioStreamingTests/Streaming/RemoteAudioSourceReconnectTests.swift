//
//  RemoteAudioSourceReconnectTests.swift
//  AudioStreamingTests
//

import Foundation
import Network
import XCTest
@testable import AudioStreaming

/// A tiny local HTTP server that streams bytes forever, like an Icecast mount,
/// and can drop each connection after a set number of chunks.
private final class LocalLiveStreamServer {
    enum Drop {
        /// The server closes the connection cleanly (FIN): the client sees a normal end.
        case clean
        /// The connection is torn down abruptly: the client sees a transport error.
        case abrupt
        /// Nothing more arrives and nobody says so: a phone walking out of Wi-Fi.
        case silent
        /// Delivery pauses for this many seconds and then goes on.
        case pause(Double)
    }

    struct Request {
        let head: String
        let receivedAt: DispatchTime
    }

    private let listener: NWListener
    private let queue = DispatchQueue(label: "local.live.stream.server")
    private let lock = NSLock()
    private var _requests: [Request] = []
    private var connections: [NWConnection] = []
    private let contentLength: Int?
    private let contentType: String
    /// Number of chunks to send on each streaming connection before dropping it, by connection index.
    private let chunksBeforeDrop: (Int) -> Int?
    private let drop: Drop
    /// The audio of a chunk, by connection index and chunk number.
    private let chunk: (Int, Int) -> Data
    private var streamingConnectionIndex = 0

    var requests: [Request] {
        lock.lock(); defer { lock.unlock() }
        return _requests
    }

    var port: UInt16 { listener.port?.rawValue ?? 0 }

    init(drop: Drop, contentLength: Int? = nil, contentType: String = "audio/mpeg",
         chunk: @escaping (Int, Int) -> Data = { _, _ in Data(repeating: 0x55, count: 4096) },
         chunksBeforeDrop: @escaping (Int) -> Int?) throws {
        self.drop = drop
        self.chunk = chunk
        self.contentLength = contentLength
        self.contentType = contentType
        self.chunksBeforeDrop = chunksBeforeDrop
        listener = try NWListener(using: .tcp, on: .any)
    }

    func start() {
        let ready = DispatchSemaphore(value: 0)
        listener.stateUpdateHandler = { state in
            if case .ready = state { ready.signal() }
        }
        listener.newConnectionHandler = { [weak self] connection in
            self?.accept(connection)
        }
        listener.start(queue: queue)
        _ = ready.wait(timeout: .now() + 5)
    }

    func stop() {
        listener.cancel()
        lock.lock()
        let open = connections
        lock.unlock()
        open.forEach { $0.cancel() }
    }

    private func accept(_ connection: NWConnection) {
        lock.lock()
        connections.append(connection)
        lock.unlock()
        connection.start(queue: queue)
        connection.receive(minimumIncompleteLength: 1, maximumLength: 64 * 1024) { [weak self] data, _, _, _ in
            guard let self, let data, let head = String(data: data, encoding: .utf8) else { return }
            self.lock.lock()
            self._requests.append(Request(head: head, receivedAt: .now()))
            self.lock.unlock()

            var header = "HTTP/1.1 200 OK\r\nContent-Type: \(self.contentType)\r\nServer: Icecast 2.4.4\r\nicy-name: Test\r\nCache-Control: no-cache\r\n"
            if let contentLength = self.contentLength {
                header += "Content-Length: \(contentLength)\r\n"
            }
            header += "Connection: close\r\n\r\n"
            connection.send(content: Data(header.utf8), completion: .contentProcessed { _ in })

            // Only an MP4 open sends a short probe (Range: bytes=0-1) and
            // cancels it; only full requests count as streaming connections.
            let isProbe = head.contains("Range: bytes=0-1")
            let limit: Int?
            var index = 0
            if isProbe {
                limit = nil
            } else {
                self.lock.lock()
                index = self.streamingConnectionIndex
                self.streamingConnectionIndex += 1
                self.lock.unlock()
                limit = self.chunksBeforeDrop(index)
            }
            self.sendChunks(on: connection, index: index, sent: 0, limit: limit)
        }
    }

    private func sendChunks(on connection: NWConnection, index: Int, sent: Int, limit: Int?) {
        if let limit, sent >= limit {
            switch drop {
            case .clean:
                connection.send(content: nil, contentContext: .finalMessage, isComplete: true,
                                completion: .contentProcessed { _ in connection.cancel() })
            case .abrupt:
                connection.forceCancel()
            case .silent:
                break
            case let .pause(seconds):
                queue.asyncAfter(deadline: .now() + seconds) { [weak self] in
                    self?.sendChunks(on: connection, index: index, sent: sent, limit: nil)
                }
            }
            return
        }
        connection.send(content: chunk(index, sent), completion: .contentProcessed { [weak self] error in
            guard error == nil else { return }
            self?.queue.asyncAfter(deadline: .now() + .milliseconds(20)) {
                self?.sendChunks(on: connection, index: index, sent: sent + 1, limit: limit)
            }
        })
    }
}

private final class SourceDelegateSpy: AudioStreamSourceDelegate {
    private let lock = NSLock()
    private(set) var bytes = 0
    private(set) var audio = Data()
    private(set) var endOfFileCount = 0
    private(set) var errors: [Error] = []
    var onEndOfFile: (() -> Void)?

    func dataAvailable(source _: CoreAudioStreamSource, data: Data) {
        lock.lock(); bytes += data.count; audio.append(data); lock.unlock()
    }

    func errorOccurred(source _: CoreAudioStreamSource, error: Error) {
        lock.lock(); errors.append(error); lock.unlock()
    }

    func endOfFileOccurred(source _: CoreAudioStreamSource) {
        lock.lock(); endOfFileCount += 1; lock.unlock()
        onEndOfFile?()
    }

    func metadataReceived(data _: [String: String]) {}
}

private final class NetStatusStub: NetStatusProvider {
    var connectionType: NetConnectionType = .wifi(connected: true)
    var isConnected: Bool { connectionType.isConnected }
    private var change: ((NetConnectionType) -> Void)?

    func start(connectionChange: @escaping (NetConnectionType) -> Void) {
        change = connectionChange
        connectionChange(connectionType)
    }

    func stop() {}

    func move(to type: NetConnectionType) {
        connectionType = type
        change?(type)
    }
}

final class RemoteAudioSourceReconnectTests: XCTestCase {
    private var server: LocalLiveStreamServer?
    private var source: RemoteAudioSource?

    override func tearDown() {
        source?.close()
        server?.stop()
        source = nil
        server = nil
        super.tearDown()
    }

    private func liveURL(port: UInt16) -> URL {
        URL(string: "http://127.0.0.1:\(port)/live")!
    }

    private func makeSource(
        port: UInt16, delegate: SourceDelegateSpy, headStart: StreamHeadStart? = nil
    ) -> RemoteAudioSource {
        let source = RemoteAudioSource(
            networking: NetworkingClient(),
            url: liveURL(port: port),
            httpMethod: nil,
            httpBody: nil,
            underlyingQueue: DispatchQueue(label: "test.remote.source"),
            httpHeaders: [:],
            headStart: headStart
        )
        source.delegate = delegate
        // Treat a connection as healthy after a fraction of a second so the test stays fast.
        source.healthyConnectionSeconds = 0.2
        return source
    }

    private func makeSource(
        port: UInt16, delegate: SourceDelegateSpy, network: NetStatusStub, headStart: StreamHeadStart? = nil
    ) -> RemoteAudioSource {
        let source = RemoteAudioSource(
            networking: NetworkingClient(),
            metadataStreamSource: MetadataStreamProcessor(parser: MetadataParser().eraseToAnyParser()),
            icycastHeadersProcessor: IcycastHeadersProcessor(),
            netStatusProvider: network,
            retrier: Retrier(interval: .seconds(1), maxInterval: 5, underlyingQueue: nil),
            url: liveURL(port: port),
            httpMethod: nil,
            httpBody: nil,
            underlyingQueue: DispatchQueue(label: "test.remote.source"),
            httpHeaders: [:],
            headStart: headStart
        )
        source.delegate = delegate
        return source
    }

    private func streamingRequests(_ server: LocalLiveStreamServer) -> [LocalLiveStreamServer.Request] {
        server.requests.filter { !$0.head.contains("Range: bytes=0-1") }
    }

    private func waitUntil(timeout: TimeInterval, _ condition: () -> Bool) {
        let deadline = Date().addingTimeInterval(timeout)
        while !condition() && Date() < deadline {
            RunLoop.current.run(until: Date().addingTimeInterval(0.02))
        }
    }

    /// A live stream whose connection is closed cleanly after it has been
    /// playing (as happens on a network handover) is reopened right away,
    /// and is not reported as the end of the file.
    func testCleanlyClosedLiveStreamReconnectsImmediately() throws {
        // First streaming connection: about 0.4 s of data, then a clean close.
        let server = try LocalLiveStreamServer(drop: .clean) { index in index == 0 ? 20 : nil }
        self.server = server
        server.start()

        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy)
        self.source = source
        source.seek(at: 0)

        waitUntil(timeout: 5) { streamingRequests(server).count >= 2 }

        let streaming = streamingRequests(server)
        XCTAssertEqual(streaming.count, 2, "the live stream should be reopened after the clean close")
        XCTAssertEqual(spy.endOfFileCount, 0, "a live stream ending is a lost connection, not end of file")
        XCTAssertTrue(spy.errors.isEmpty)

        // The reopen should not pay for the retrier's one second delay.
        let gapNanos = streaming[1].receivedAt.uptimeNanoseconds - streaming[0].receivedAt.uptimeNanoseconds
        let expectedFirstConnectionNanos: UInt64 = 20 * 20_000_000
        XCTAssertLessThan(gapNanos, expectedFirstConnectionNanos + 600_000_000)

        XCTAssertEqual(server.requests.count, 2, "neither the first open nor the reopen sends a probe")

        let bytesBefore = spy.bytes
        waitUntil(timeout: 2) { spy.bytes > bytesBefore }
        XCTAssertGreaterThan(spy.bytes, bytesBefore, "audio keeps flowing from the new connection")
    }

    /// The same for a transport error (connection reset), e.g. Wi-Fi going away.
    func testAbruptlyDroppedLiveStreamReconnectsImmediately() throws {
        let server = try LocalLiveStreamServer(drop: .abrupt) { index in index == 0 ? 20 : nil }
        self.server = server
        server.start()

        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy)
        self.source = source
        source.seek(at: 0)

        waitUntil(timeout: 5) { streamingRequests(server).count >= 2 }

        let streaming = streamingRequests(server)
        XCTAssertEqual(streaming.count, 2)
        XCTAssertEqual(spy.endOfFileCount, 0)
        let gapNanos = streaming[1].receivedAt.uptimeNanoseconds - streaming[0].receivedAt.uptimeNanoseconds
        XCTAssertLessThan(gapNanos, 20 * 20_000_000 + 600_000_000)
    }

    /// A server that keeps cutting us off right away is not reconnected forever:
    /// after the allowed rapid reconnects the clean end is reported as before.
    func testRepeatedShortLivedLiveConnectionsEventuallyEnd() throws {
        let server = try LocalLiveStreamServer(drop: .clean) { _ in 2 }
        self.server = server
        server.start()

        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy)
        source.healthyConnectionSeconds = 60
        self.source = source
        source.seek(at: 0)

        waitUntil(timeout: 5) { spy.endOfFileCount > 0 }

        XCTAssertEqual(spy.endOfFileCount, 1)
        XCTAssertEqual(streamingRequests(server).count, 1 + source.maxRapidReconnects)
    }

    /// The first audio of a live stream comes from the first request, so a station
    /// change pays for one connection, not two.
    func testLiveStreamStartsWithASingleRequest() throws {
        let server = try LocalLiveStreamServer(drop: .clean) { _ in nil }
        self.server = server
        server.start()

        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy)
        self.source = source
        source.seek(at: 0)

        waitUntil(timeout: 5) { spy.bytes > 8 * 4096 }

        XCTAssertGreaterThan(spy.bytes, 8 * 4096)
        XCTAssertEqual(server.requests.count, 1)
        XCTAssertEqual(streamingRequests(server).count, 1)
        XCTAssertTrue(spy.errors.isEmpty)
    }

    /// MP4 still finds out whether the server can seek before it is parsed, and
    /// none of the first, unprepared response reaches the parser.
    func testMp4StillChecksForSeekingBeforeParsing() throws {
        let server = try LocalLiveStreamServer(drop: .clean, contentLength: 1 << 20,
                                               contentType: "audio/mp4") { _ in nil }
        self.server = server
        server.start()

        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy)
        self.source = source
        source.seek(at: 0)

        waitUntil(timeout: 5) { server.requests.count >= 2 }

        XCTAssertGreaterThanOrEqual(server.requests.count, 2)
        XCTAssertFalse(server.requests[0].head.contains("Range:"))
        XCTAssertTrue(server.requests[1].head.contains("Range: bytes=0-1"))
        XCTAssertEqual(spy.bytes, 0)
    }

    /// A finite file (known length) still ends normally.
    func testFiniteFileStillReportsEndOfFile() throws {
        let length = 10 * 4096
        let server = try LocalLiveStreamServer(drop: .clean, contentLength: length) { _ in 10 }
        self.server = server
        server.start()

        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy)
        self.source = source
        source.seek(at: 0)

        waitUntil(timeout: 5) { spy.endOfFileCount > 0 }

        XCTAssertEqual(spy.endOfFileCount, 1)
        XCTAssertEqual(streamingRequests(server).count, 1)
    }

    /// A connection that goes quiet without an error is replaced within a few
    /// seconds instead of after the sixty second request timeout.
    func testSilentLiveStreamIsTakenOverByASecondConnection() throws {
        let server = try LocalLiveStreamServer(drop: .silent) { index in index == 0 ? 20 : nil }
        self.server = server
        server.start()
        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy, network: NetStatusStub())
        var replaced = 0
        source.onConnectionReplaced = { replaced += 1 }
        self.source = source
        source.seek(at: 0)

        waitUntil(timeout: 5) { spy.bytes > 40 * 4096 }

        XCTAssertGreaterThan(spy.bytes, 40 * 4096, "audio keeps coming from the second connection")
        XCTAssertEqual(server.requests.count, 2)
        XCTAssertEqual(replaced, 1)
        XCTAssertEqual(spy.endOfFileCount, 0)
        XCTAssertTrue(spy.errors.isEmpty)
    }

    /// Leaving Wi-Fi opens the second connection at once, without waiting to
    /// notice the silence.
    func testLeavingWifiReplacesTheConnectionWithoutWaitingForAStall() throws {
        let server = try LocalLiveStreamServer(drop: .silent) { index in index == 0 ? 20 : nil }
        self.server = server
        server.start()
        let spy = SourceDelegateSpy()
        let network = NetStatusStub()
        let source = makeSource(port: server.port, delegate: spy, network: network)
        source.liveConnectionPolicy.minimumStallSeconds = 60
        self.source = source
        source.seek(at: 0)
        waitUntil(timeout: 5) { spy.bytes >= 20 * 4096 }

        let leftAt = DispatchTime.now()
        network.move(to: .cellular(connected: true))
        waitUntil(timeout: 5) { spy.bytes > 40 * 4096 }

        XCTAssertGreaterThan(spy.bytes, 40 * 4096)
        let requests = server.requests
        XCTAssertEqual(requests.count, 2)
        let delay = Double(requests[1].receivedAt.uptimeNanoseconds - leftAt.uptimeNanoseconds) / 1e9
        XCTAssertLessThan(delay, 0.5)
    }

    /// When the old connection survives the change it keeps playing, and nothing
    /// from the second connection is heard.
    func testSurvivingConnectionIsKeptAfterAPathChange() throws {
        let server = try LocalLiveStreamServer(drop: .silent) { _ in nil }
        self.server = server
        server.start()
        let spy = SourceDelegateSpy()
        let network = NetStatusStub()
        let source = makeSource(port: server.port, delegate: spy, network: network)
        source.liveConnectionPolicy.pathChangeTrialSeconds = 1
        var replaced = 0
        source.onConnectionReplaced = { replaced += 1 }
        self.source = source
        source.seek(at: 0)
        waitUntil(timeout: 5) { spy.bytes > 10 * 4096 }

        network.move(to: .cellular(connected: true))
        waitUntil(timeout: 3) { false }

        XCTAssertEqual(server.requests.count, 2)
        XCTAssertEqual(replaced, 0)
    }

    /// Joining Wi-Fi leaves the mobile connection working, so nothing is reopened.
    func testJoiningWifiOpensNothing() throws {
        let server = try LocalLiveStreamServer(drop: .silent) { _ in nil }
        self.server = server
        server.start()
        let spy = SourceDelegateSpy()
        let network = NetStatusStub()
        network.connectionType = .cellular(connected: true)
        let source = makeSource(port: server.port, delegate: spy, network: network)
        self.source = source
        source.seek(at: 0)
        waitUntil(timeout: 5) { spy.bytes > 10 * 4096 }

        network.move(to: .wifi(connected: true))
        waitUntil(timeout: 1) { false }

        XCTAssertEqual(server.requests.count, 1)
    }

    /// Closing while the second connection is open leaves nothing running.
    func testClosingDropsTheSecondConnection() throws {
        let server = try LocalLiveStreamServer(drop: .silent) { index in index == 0 ? 20 : nil }
        self.server = server
        server.start()
        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy, network: NetStatusStub())
        source.liveConnectionPolicy.takeoverSilenceSeconds = 60
        self.source = source
        source.seek(at: 0)
        waitUntil(timeout: 5) { server.requests.count == 2 }
        XCTAssertEqual(server.requests.count, 2)

        source.close()
        let bytes = spy.bytes
        waitUntil(timeout: 3) { false }

        XCTAssertEqual(spy.bytes, bytes)
        XCTAssertEqual(server.requests.count, 2)
    }

    /// A station that pauses regularly is not given a second connection each time.
    func testRegularPausesRaiseTheStallLimit() {
        var gaps = DeliveryGaps()
        let policy = LiveConnectionPolicy()
        gaps.record(8)
        XCTAssertEqual(policy.stallSeconds(typicalGap: gaps.typical), policy.minimumStallSeconds,
                       "one hiccup is not a habit")
        gaps.record(5)
        gaps.record(5)
        XCTAssertEqual(policy.stallSeconds(typicalGap: gaps.typical), 7.5)
    }

    /// A short pause resumes on the same connection.
    func testShortPauseKeepsTheConnection() throws {
        let server = try LocalLiveStreamServer(drop: .pause(0.8)) { index in index == 0 ? 20 : nil }
        self.server = server
        server.start()
        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy, network: NetStatusStub())
        self.source = source
        source.seek(at: 0)

        waitUntil(timeout: 5) { spy.bytes > 40 * 4096 }

        XCTAssertGreaterThan(spy.bytes, 40 * 4096)
        XCTAssertEqual(server.requests.count, 1)
    }

    /// A station that delivers in bursts keeps its connection while there is
    /// audio left to play, even when a second connection is ready.
    func testBurstyStationKeepsItsConnectionWhileAudioIsLeft() throws {
        let server = try LocalLiveStreamServer(drop: .pause(2.5)) { index in index == 0 ? 20 : nil }
        self.server = server
        server.start()
        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy, network: NetStatusStub())
        source.bufferedSeconds = { 4 }
        var replaced = 0
        source.onConnectionReplaced = { replaced += 1 }
        self.source = source
        source.seek(at: 0)

        waitUntil(timeout: 6) { spy.bytes > 40 * 4096 }

        XCTAssertGreaterThan(spy.bytes, 40 * 4096)
        XCTAssertLessThanOrEqual(server.requests.count, 2)
        XCTAssertEqual(replaced, 0)
    }

    /// With plenty of audio left, a pause doesn't cost a connection at all.
    func testNoSecondConnectionWhilePlentyOfAudioIsLeft() throws {
        let server = try LocalLiveStreamServer(drop: .silent) { index in index == 0 ? 20 : nil }
        self.server = server
        server.start()
        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy, network: NetStatusStub())
        let buffered = Atomic<Double>(20)
        source.bufferedSeconds = { buffered.value }
        self.source = source
        source.seek(at: 0)
        waitUntil(timeout: 3) { false }
        XCTAssertEqual(server.requests.count, 1)

        buffered.write { $0 = 1 }
        waitUntil(timeout: 4) { spy.bytes > 40 * 4096 }

        XCTAssertGreaterThan(spy.bytes, 40 * 4096, "it still takes over before the audio runs out")
        XCTAssertEqual(server.requests.count, 2)
    }

    func testSlowStationsGetLongerToConnect() {
        let policy = LiveConnectionPolicy()
        XCTAssertEqual(policy.connectTimeout(attempt: 1, slowestConnect: 0.5), 2.5)
        XCTAssertEqual(policy.connectTimeout(attempt: 1, slowestConnect: 8), 12)
    }

    /// What every listener of a station hears: chunk `number` is always the same.
    private static func broadcast(_ number: Int) -> Data {
        var value = UInt32(truncatingIfNeeded: number &+ 1) &* 2_654_435_761
        return Data((0 ..< 4096).map { _ in
            value = value &* 1_664_525 &+ 1_013_904_223
            return UInt8(truncatingIfNeeded: value >> 24)
        })
    }

    /// A new connection starts a little in the past, and playback goes on exactly
    /// where the old one stopped, however the old one was lost.
    func testNewConnectionContinuesWhereTheOldOneStopped() throws {
        for drop in [LocalLiveStreamServer.Drop.clean, .abrupt, .silent] {
            let server = try LocalLiveStreamServer(
                drop: drop,
                chunk: { index, sent in Self.broadcast(index == 0 ? sent : 12 + sent) },
                chunksBeforeDrop: { index in index == 0 ? 20 : nil }
            )
            server.start()
            let spy = SourceDelegateSpy()
            let source = makeSource(port: server.port, delegate: spy, network: NetStatusStub())
            source.healthyConnectionSeconds = 0.2
            var joins: [Int?] = []
            source.onConnectionJoined = { joins.append($0) }
            source.seek(at: 0)

            waitUntil(timeout: 6) { spy.bytes > 40 * 4096 }
            source.close()

            let expected = (0 ..< 60).reduce(into: Data()) { $0.append(Self.broadcast($1)) }
            XCTAssertGreaterThan(spy.bytes, 40 * 4096, "\(drop)")
            XCTAssertEqual(spy.audio, expected.prefix(spy.audio.count), "nothing repeated or missing after \(drop)")
            XCTAssertEqual(joins.count, 1, "\(drop)")
            server.stop()
        }
    }

    /// A connection taken over from a head start gets the same help when it goes quiet.
    func testSilentHeadStartConnectionIsTakenOver() throws {
        let server = try LocalLiveStreamServer(drop: .silent) { index in index == 0 ? 20 : nil }
        self.server = server
        server.start()
        let headStart = StreamHeadStart(url: liveURL(port: server.port))
        waitUntil(timeout: 0.2) { false }
        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy, network: NetStatusStub(), headStart: headStart)
        self.source = source
        source.seek(at: 0)

        waitUntil(timeout: 6) { spy.bytes > 40 * 4096 }

        XCTAssertGreaterThan(spy.bytes, 40 * 4096)
        XCTAssertEqual(server.requests.count, 2)
        XCTAssertEqual(spy.endOfFileCount, 0)
        XCTAssertTrue(spy.errors.isEmpty)
    }

    /// A source that is given a head start plays from that connection, including
    /// what arrived before the source existed, and opens none of its own.
    func testHeadStartIsTakenOverWithoutASecondRequest() throws {
        let server = try LocalLiveStreamServer(drop: .clean) { _ in nil }
        self.server = server
        server.start()

        let firstData = expectation(description: "first audio is reported once, before anyone takes over")
        let headStart = StreamHeadStart(url: liveURL(port: server.port), onFirstData: { firstData.fulfill() })
        waitUntil(timeout: 0.5) { false }
        wait(for: [firstData], timeout: 0)
        XCTAssertEqual(server.requests.count, 1)

        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy, headStart: headStart)
        self.source = source
        source.seek(at: 0)

        // The server sends one 4 KB chunk every 20 ms, so this much at once can only be the held audio.
        waitUntil(timeout: 0.1) { spy.bytes >= 10 * 4096 }
        XCTAssertGreaterThanOrEqual(spy.bytes, 10 * 4096)

        let bytesBefore = spy.bytes
        waitUntil(timeout: 2) { spy.bytes > bytesBefore }
        XCTAssertGreaterThan(spy.bytes, bytesBefore, "audio keeps flowing after the takeover")
        XCTAssertEqual(server.requests.count, 1)
        XCTAssertTrue(spy.errors.isEmpty)
    }

    /// A taken-over connection that drops later is reopened like any other.
    func testHeadStartConnectionReconnectsAfterADrop() throws {
        let server = try LocalLiveStreamServer(drop: .clean) { index in index == 0 ? 40 : nil }
        self.server = server
        server.start()

        let headStart = StreamHeadStart(url: liveURL(port: server.port))
        waitUntil(timeout: 0.2) { false }
        let spy = SourceDelegateSpy()
        let source = makeSource(port: server.port, delegate: spy, headStart: headStart)
        self.source = source
        source.seek(at: 0)

        waitUntil(timeout: 5) { server.requests.count >= 2 && spy.bytes > 60 * 4096 }
        XCTAssertEqual(server.requests.count, 2)
        XCTAssertGreaterThan(spy.bytes, 60 * 4096)
        XCTAssertEqual(spy.endOfFileCount, 0)
    }

    /// A cancelled, dead or mismatched head start is never waited for.
    func testUnusableHeadStartFallsBackToANormalOpen() throws {
        let server = try LocalLiveStreamServer(drop: .abrupt) { index in index == 0 ? 1 : nil }
        self.server = server
        server.start()

        let dead = StreamHeadStart(url: liveURL(port: server.port))
        waitUntil(timeout: 0.5) { false }
        let cancelled = StreamHeadStart(url: liveURL(port: server.port))
        cancelled.cancel()
        let other = StreamHeadStart(url: URL(string: "http://127.0.0.1:\(server.port)/other")!)

        for headStart in [dead, cancelled, other] {
            let spy = SourceDelegateSpy()
            let source = makeSource(port: server.port, delegate: spy, headStart: headStart)
            source.seek(at: 0)
            waitUntil(timeout: 3) { spy.bytes > 4 * 4096 }
            XCTAssertGreaterThan(spy.bytes, 4 * 4096)
            XCTAssertTrue(spy.errors.isEmpty)
            source.close()
        }
    }
}
