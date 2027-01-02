//
//  RefusedConnectionTests.swift
//  AudioStreamingTests
//

import Foundation
import Network
import XCTest
@testable import AudioStreaming

/// A local station that decides per connection whether it lets the player in.
private final class LocalDoor {
    enum Answer {
        /// Closes the connection without a word.
        case refuse
        case status(Int)
        /// Streams this many chunks of 20 ms, then breaks off. `nil` goes on forever.
        case play(chunks: Int?)
    }

    private let listener: NWListener
    private let queue = DispatchQueue(label: "local.door")
    private let lock = NSLock()
    private var _arrivals: [Double] = []
    private var connections: [NWConnection] = []
    private let startedAt = DispatchTime.now()
    /// Gets the number of tries before this one and the seconds since the server started.
    private let answer: (Int, Double) -> Answer

    /// Seconds from the server's start to every connection.
    var arrivals: [Double] {
        lock.lock(); defer { lock.unlock() }
        return _arrivals
    }

    /// The system repeats a request by itself when the server hangs up on it.
    /// Connections that close together are one try of the player.
    var tries: [Double] { Self.tries(in: arrivals) }

    private static func tries(in arrivals: [Double]) -> [Double] {
        arrivals.reduce(into: [Double]()) { tries, arrival in
            if arrival - (tries.last ?? -1) > 0.5 { tries.append(arrival) }
        }
    }

    var url: URL { URL(string: "http://127.0.0.1:\(listener.port?.rawValue ?? 0)/live")! }

    init(answer: @escaping (Int, Double) -> Answer) throws {
        self.answer = answer
        let parameters = NWParameters.tcp
        parameters.requiredLocalEndpoint = .hostPort(host: "127.0.0.1", port: .any)
        listener = try NWListener(using: parameters)
        let ready = DispatchSemaphore(value: 0)
        listener.stateUpdateHandler = { if case .ready = $0 { ready.signal() } }
        listener.newConnectionHandler = { [weak self] in self?.accept($0) }
        listener.start(queue: queue)
        _ = ready.wait(timeout: .now() + 5)
    }

    func stop() {
        listener.cancel()
        queue.sync { connections.forEach { $0.cancel() } }
    }

    private func accept(_ connection: NWConnection) {
        connections.append(connection)
        let now = startedAt.secondsUntilNow
        lock.lock()
        _arrivals.append(now)
        let earlierTries = Self.tries(in: _arrivals).count - 1
        lock.unlock()
        connection.start(queue: queue)
        connection.receive(minimumIncompleteLength: 1, maximumLength: 64 * 1024) { [weak self] data, _, _, _ in
            guard let self, data != nil else { return }
            switch self.answer(earlierTries, now) {
            case .refuse:
                connection.forceCancel()
            case let .status(code):
                let reply = "HTTP/1.1 \(code) No\r\nContent-Type: text/plain\r\nContent-Length: 2\r\nConnection: close\r\n\r\nno"
                connection.send(content: Data(reply.utf8), completion: .contentProcessed { _ in connection.cancel() })
            case let .play(chunks):
                let head = "HTTP/1.1 200 OK\r\nContent-Type: audio/mpeg\r\nicy-name: Test\r\nConnection: close\r\n\r\n"
                connection.send(content: Data(head.utf8), completion: .contentProcessed { _ in })
                self.play(on: connection, left: chunks)
            }
        }
    }

    private func play(on connection: NWConnection, left: Int?) {
        if left == 0 {
            connection.forceCancel()
            return
        }
        connection.send(content: Data(repeating: 0x55, count: 4096), completion: .contentProcessed { [weak self] error in
            guard error == nil else { return }
            self?.queue.asyncAfter(deadline: .now() + .milliseconds(20)) {
                self?.play(on: connection, left: left.map { $0 - 1 })
            }
        })
    }
}

private final class Listener: AudioStreamSourceDelegate {
    private let lock = NSLock()
    private var _lastAudioAt: DispatchTime?
    private var _errors = 0
    var lastAudioAt: DispatchTime? { lock.lock(); defer { lock.unlock() }; return _lastAudioAt }
    var errors: Int { lock.lock(); defer { lock.unlock() }; return _errors }

    func dataAvailable(source _: CoreAudioStreamSource, data _: Data) {
        lock.lock(); _lastAudioAt = .now(); lock.unlock()
    }

    func errorOccurred(source _: CoreAudioStreamSource, error _: Error) {
        lock.lock(); _errors += 1; lock.unlock()
    }

    func endOfFileOccurred(source _: CoreAudioStreamSource) {}
    func metadataReceived(data _: [String: String]) {}
}

private final class PathStub: NetStatusProvider {
    private(set) var connectionType: NetConnectionType = .wifi(connected: true)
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

final class RefusedConnectionTests: XCTestCase {
    private var door: LocalDoor?
    private var source: RemoteAudioSource?
    private let listener = Listener()
    private let path = PathStub()

    override func tearDown() {
        source?.close()
        door?.stop()
        super.tearDown()
    }

    private func open(_ door: LocalDoor, spacedOut: Bool = false,
                      configure: (RemoteAudioSource) -> Void = { _ in })
    {
        let source = RemoteAudioSource(
            networking: NetworkingClient(),
            metadataStreamSource: MetadataStreamProcessor(parser: MetadataParser().eraseToAnyParser()),
            icycastHeadersProcessor: IcycastHeadersProcessor(),
            netStatusProvider: path,
            retrier: Retrier(firstInterval: 1, maxInterval: 5, underlyingQueue: nil),
            url: door.url,
            httpMethod: nil,
            httpBody: nil,
            underlyingQueue: DispatchQueue(label: "test.refused.source"),
            httpHeaders: [:]
        )
        source.delegate = listener
        source.retrierTimeout.startsAtLongestWait = spacedOut
        configure(source)
        self.door = door
        self.source = source
        source.seek(at: 0)
    }

    private func wait(_ seconds: Double, until condition: () -> Bool = { false }) {
        let deadline = Date().addingTimeInterval(seconds)
        while !condition(), Date() < deadline {
            RunLoop.current.run(until: Date().addingTimeInterval(0.02))
        }
    }

    private func gaps(_ times: [Double]) -> [Double] {
        zip(times.dropFirst(), times).map { $0 - $1 }
    }

    func testWaitsGrowUpToTheLongest() {
        let retrier = Retrier(firstInterval: 1, maxInterval: 5, underlyingQueue: nil)
        XCTAssertEqual((0 ..< 7).map(retrier.interval(forRetry:)), [1, 1, 2, 4, 5, 5, 5])
        retrier.startsAtLongestWait = true
        XCTAssertEqual((0 ..< 3).map(retrier.interval(forRetry:)), [5, 5, 5])
    }

    /// The wait started at one second again on every retry, however often it was refused.
    func testAServerThatRefusesIsAskedLessAndLess() throws {
        let door = try LocalDoor { _, _ in .refuse }
        open(door)
        wait(8)
        let gaps = gaps(door.tries)
        print("refused for 8 s: \(door.arrivals.count) connections, tries at \(door.tries)")
        XCTAssertEqual(gaps.count, 3, "\(gaps)")
        for (gap, expected) in zip(gaps, [1.0, 1, 2]) {
            XCTAssertEqual(gap, expected, accuracy: 0.5)
        }
    }

    func testSpacedOutRetriesStartWithTheLongestWait() throws {
        let door = try LocalDoor { _, _ in .refuse }
        open(door, spacedOut: true)
        wait(6)
        XCTAssertEqual(door.tries.count, 2)
        XCTAssertEqual(gaps(door.tries).first ?? 0, 5, accuracy: 0.5)
    }

    /// An error reply goes to the app at once. It is not asked for again here.
    func testAnErrorReplyIsNotRetried() throws {
        let door = try LocalDoor { _, _ in .status(403) }
        open(door)
        wait(3)
        XCTAssertEqual(door.arrivals.count, 1)
        XCTAssertEqual(listener.errors, 1)
    }

    /// A station that is gone for a moment comes back as quickly as before.
    func testMusicReturnsQuicklyAfterAShortOutage() throws {
        let door = try LocalDoor { _, seconds in
            seconds < 0.3 ? .play(chunks: 20) : seconds < 2 ? .refuse : .play(chunks: nil)
        }
        open(door) { $0.healthyConnectionSeconds = 0.2 }
        wait(2)
        let returned = DispatchTime.now()
        wait(3) { (self.listener.lastAudioAt ?? returned) > returned }
        XCTAssertGreaterThan(listener.lastAudioAt ?? returned, returned)
        XCTAssertLessThan(returned.secondsUntilNow, 1.5)
    }

    /// Being refused over Wi-Fi says nothing about mobile data.
    func testAnotherNetworkIsTriedAtOnce() throws {
        let door = try LocalDoor { tries, _ in tries == 0 ? .refuse : .play(chunks: nil) }
        open(door, spacedOut: true)
        wait(1)
        XCTAssertEqual(door.tries.count, 1)
        path.move(to: .cellular(connected: true))
        wait(1) { self.listener.lastAudioAt != nil }
        XCTAssertNotNil(listener.lastAudioAt)
        XCTAssertEqual(door.tries.count, 2)
    }

    /// A station that gives audio and breaks off every few seconds still plays,
    /// so its waits stay short.
    func testAStationThatKeepsGivingAudioKeepsShortWaits() throws {
        let door = try LocalDoor { _, _ in .play(chunks: 20) }
        open(door) {
            $0.healthyConnectionSeconds = 60
            $0.maxRapidReconnects = 0
            $0.acceptedConnectionSeconds = 0.2
        }
        wait(8)
        XCTAssertGreaterThanOrEqual(door.tries.count, 5)
        XCTAssertLessThan(gaps(door.tries).max() ?? 9, 2)
    }

    func testClosingEndsTheRetries() throws {
        let door = try LocalDoor { _, _ in .refuse }
        open(door)
        wait(1.5)
        source?.close()
        let before = door.arrivals.count
        wait(3)
        XCTAssertEqual(door.arrivals.count, before)
    }
}
