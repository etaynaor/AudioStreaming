// handoverbench <url> <startSeconds> <runSeconds>
// Plays a stream like the app does, including the app's own recovery after a
// stall, and prints one JSON line with every silence (from the player's states).
import AudioStreaming
import Foundation

let args = CommandLine.arguments
let url = URL(string: args[1])!
let required = Double(args[2])!
let runSeconds = Double(args[3])!

final class Bench: AudioPlayerDelegate {
    var player: AudioPlayer!
    let began = Date()
    var firstAudio: Double?
    var silentSince: Double?
    var silences: [[Double]] = []
    var events: [String] = []
    /// Time and repeated bytes dropped for every new connection, -1 when they didn't line up.
    var joins: [[Double]] = []
    var watchdog: Timer?
    var now: Double { Date().timeIntervalSince(began) }

    func start() {
        player?.delegate = nil
        player?.stop()
        player = AudioPlayer(configuration: AudioPlayerConfiguration(
            flushQueueOnSeek: false, bufferSizeInSeconds: 30, secondsRequiredToStartPlaying: required,
            gracePeriodAfterSeekInSeconds: 0.5, secondsRequiredToStartPlayingAfterBufferUnderrun: 5, enableLogs: false))
        player.volume = 0
        player.delegate = self
        #if JOIN
        player.onLiveConnectionJoined = { repeated in
            DispatchQueue.main.async { self.joins.append([self.now, repeated.map(Double.init) ?? -1]) }
        }
        #endif
        player.play(url: url)
    }

    // RadioSession: 11 s of rebuffering, or a player error, stops the player,
    // waits 2 s and starts the same stream again.
    func recover(_ why: String) {
        watchdog?.invalidate(); watchdog = nil
        events.append(String(format: "%.2f app-restart %@", now, why))
        if silentSince == nil { silentSince = now }
        player.delegate = nil
        player.stop()
        Timer.scheduledTimer(withTimeInterval: 2, repeats: false) { _ in self.start() }
    }

    func audioPlayerStateChanged(player: AudioPlayer, with newState: AudioPlayerState, previous: AudioPlayerState) {
        guard player === self.player else { return }
        events.append(String(format: "%.2f %@", now, "\(newState)"))
        if newState == .playing {
            watchdog?.invalidate(); watchdog = nil
            if firstAudio == nil { firstAudio = now }
            if let since = silentSince { silences.append([since, now - since]); silentSince = nil }
        } else if newState == .bufferring, firstAudio != nil {
            if silentSince == nil { silentSince = now }
            if watchdog == nil {
                watchdog = Timer.scheduledTimer(withTimeInterval: 11, repeats: false) { _ in self.recover("stall") }
            }
        }
    }
    func audioPlayerDidFinishPlaying(player: AudioPlayer, entryId: AudioEntryId, stopReason: AudioPlayerStopReason,
                                     progress: Double, duration: Double) {
        if player === self.player, stopReason == .eof { recover("eof") }
    }
    func audioPlayerUnexpectedError(player: AudioPlayer, error: AudioPlayerError) {
        if player === self.player { recover("error \(error)") }
    }
    func audioPlayerDidStartPlaying(player: AudioPlayer, with entryId: AudioEntryId) {}
    func audioPlayerDidFinishBuffering(player: AudioPlayer, with entryId: AudioEntryId) {}
    func audioPlayerDidCancel(player: AudioPlayer, queuedItems: [AudioEntryId]) {}
    func audioPlayerDidReadMetadata(player: AudioPlayer, metadata: [String: String]) {}
}

let bench = Bench()
bench.start()
RunLoop.main.run(until: Date().addingTimeInterval(runSeconds))
if let since = bench.silentSince { bench.silences.append([since, bench.now - since]) }
let result: [String: Any] = [
    "start_s": bench.firstAudio as Any? ?? NSNull(),
    "silence_s": bench.silences.reduce(0) { $0 + $1[1] },
    "silences": bench.silences, "joins": bench.joins, "events": bench.events]
// Quitting with a running player leaves its session behind in coreaudiod.
bench.watchdog?.invalidate()
bench.player.delegate = nil
bench.player.stop()
RunLoop.main.run(until: Date().addingTimeInterval(0.5))
bench.player = nil
RunLoop.main.run(until: Date().addingTimeInterval(0.2))
print(String(data: try JSONSerialization.data(withJSONObject: result), encoding: .utf8)!)
exit(0)
