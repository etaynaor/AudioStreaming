import Foundation

/// Joins a replacement connection to the audio that came before it.
///
/// Live servers start a new listener with a few seconds of recent audio, byte for
/// byte what earlier listeners got. Where the new connection starts inside audio
/// that was already decoded, the repeated part is dropped and playback goes on
/// exactly where the old connection stopped. When nothing matches, the new audio
/// is passed on as it is.
///
/// Not thread safe: use it on the decoding queue only.
final class LiveStreamJoiner {
    private enum State {
        case passing
        /// Collecting the start of a new connection until it can be placed.
        case matching(Data)
        /// Dropping what was already decoded. `at` is the next position in `recent`.
        case skipping(at: Int)
    }

    /// Audio needed to look for a match.
    static let probeBytes = 1024
    /// Repetitive audio such as silence fits in several places. This much is
    /// collected to tell them apart before giving up.
    static let maxProbeBytes = 32 * 1024
    private static let maxCandidates = 256

    /// How much of the past is kept. It has to cover what servers send at once.
    private let keptBytes: Int
    private var recent = Data()
    private var state = State.passing

    /// Called for every new connection: how many repeated bytes are dropped, or
    /// `nil` when it doesn't start inside what was already decoded.
    var onJoin: ((Int?) -> Void)?

    init(keptBytes: Int = 2 * 1024 * 1024) {
        self.keptBytes = keptBytes
    }

    /// Forgets everything, for a stream that starts over.
    func reset() {
        recent = Data()
        state = .passing
    }

    /// The next audio comes from a new connection to the same stream.
    func connectionReplaced() {
        guard !recent.isEmpty else { return }
        state = .matching(Data())
    }

    /// Takes audio from the connection and returns what has to be decoded.
    func process(_ audio: Data) -> Data {
        switch state {
        case .passing:
            return pass(audio)
        case let .matching(collected):
            return match(collected + audio)
        case let .skipping(at: position):
            return skip(audio, from: position)
        }
    }

    private func pass(_ audio: Data) -> Data {
        recent.append(audio)
        // Trimmed rarely, because it moves everything that stays.
        if recent.count > 2 * keptBytes {
            recent = Data(recent.suffix(keptBytes))
        }
        return audio
    }

    private func match(_ collected: Data) -> Data {
        guard collected.count >= Self.probeBytes else {
            state = .matching(collected)
            return Data()
        }
        let places = places(of: collected)
        if places.count == 1 {
            onJoin?(recent.count - places[0])
            return skip(collected, from: places[0])
        }
        if places.count > 1, places.count <= Self.maxCandidates, collected.count < Self.maxProbeBytes {
            state = .matching(collected)
            return Data()
        }
        onJoin?(nil)
        state = .passing
        return pass(collected)
    }

    private func skip(_ audio: Data, from position: Int) -> Data {
        let known = min(audio.count, recent.count - position)
        guard recent.dropFirst(position).prefix(known) == audio.prefix(known) else {
            // The server went on with something else.
            state = .passing
            return pass(audio)
        }
        guard position + known == recent.count else {
            state = .skipping(at: position + known)
            return Data()
        }
        state = .passing
        return pass(Data(audio.dropFirst(known)))
    }

    /// Positions in `recent` from which it goes on like `collected`, as far as both reach.
    private func places(of collected: Data) -> [Int] {
        let probe = Data(collected.prefix(Self.probeBytes))
        var found: [Int] = []
        var searchFrom = recent.startIndex
        while found.count <= Self.maxCandidates,
              let range = recent.range(of: probe, in: searchFrom ..< recent.endIndex)
        {
            let known = min(collected.count, recent.endIndex - range.lowerBound)
            if recent[range.lowerBound...].prefix(known) == collected.prefix(known) {
                found.append(range.lowerBound - recent.startIndex)
            }
            searchFrom = range.lowerBound + 1
        }
        return found
    }
}
