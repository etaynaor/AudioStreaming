import Foundation

/// When a live stream that has gone quiet gets a second connection, and when
/// that connection takes over.
struct LiveConnectionPolicy {
    var checkInterval = 0.5
    /// Quiet time before a second connection is opened.
    var minimumStallSeconds = 1.0
    /// Room above the pauses a station normally makes between deliveries.
    var gapMargin = 1.5
    /// Quiet time after which the old connection is considered gone.
    var takeoverSilenceSeconds = 1.0
    /// The second connection takes over when less decoded audio than this is left.
    var lowBufferSeconds = 1.5
    /// With more decoded audio than this left, a quiet connection can wait.
    var comfortableBufferSeconds = 5.0
    /// After this long without a second connection, earlier attempts are forgotten.
    var calmSeconds = 60.0
    /// How long the old connection gets to prove it survived a path change.
    var pathChangeTrialSeconds = 5.0
    var maxHeldBytes = 4 * 1024 * 1024

    func stallSeconds(typicalGap: Double) -> Double {
        max(minimumStallSeconds, typicalGap * gapMargin)
    }

    /// Later attempts wait longer, so a slow network still gets through.
    /// A station that was slow to answer before gets the time it needs.
    func connectTimeout(attempt: Int, slowestConnect: Double) -> Double {
        max(min(2.5 + 1.5 * Double(max(0, attempt - 1)), 10), min(slowestConnect * 1.5, 30))
    }

    /// Limits the extra connections a station or network with trouble can cause.
    func retryDelay(attempt: Int) -> Double {
        attempt <= 1 ? 0.5 : min(pow(2, Double(attempt - 1)), 30)
    }
}

/// Learns how long a station normally pauses between deliveries. It takes the
/// second longest pause, so one network hiccup doesn't count as normal.
struct DeliveryGaps {
    private var longest = 0.0
    private(set) var typical = 0.0

    mutating func record(_ gap: Double) {
        if gap > longest {
            typical = longest
            longest = gap
        } else if gap > typical {
            typical = gap
        }
    }
}

/// A second connection to the same live stream, holding its audio until needed.
final class StandbyConnection {
    enum Reason {
        case stalled
        case pathChanged
    }

    let client: NetworkingClient
    let stream: NetworkDataStream
    let reason: Reason
    let openedAt = DispatchTime.now()
    var response: HTTPURLResponse?
    private(set) var held: [Data] = []
    private(set) var heldBytes = 0

    var hasAudio: Bool { heldBytes > 0 }

    init(client: NetworkingClient, stream: NetworkDataStream, reason: Reason) {
        self.client = client
        self.stream = stream
        self.reason = reason
    }

    func hold(_ data: Data) {
        held.append(data)
        heldBytes += data.count
    }

    func cancel() {
        stream.cancel()
        client.remove(task: stream)
    }
}

extension DispatchTime {
    var secondsUntilNow: Double {
        Double(DispatchTime.now().uptimeNanoseconds - uptimeNanoseconds) / 1_000_000_000
    }
}
