// startbench <label> <stationID> <url> <requiredSeconds>: prints one JSON line with the seconds from play() to .playing.
import AudioStreaming
import Foundation

final class Watch: AudioPlayerDelegate {
    var playing: Date?
    var error: String?
    func audioPlayerDidStartPlaying(player: AudioPlayer, with entryId: AudioEntryId) {}
    func audioPlayerDidFinishBuffering(player: AudioPlayer, with entryId: AudioEntryId) {}
    func audioPlayerStateChanged(player: AudioPlayer, with newState: AudioPlayerState, previous: AudioPlayerState) {
        if newState == .playing, playing == nil { playing = Date() }
    }
    func audioPlayerDidFinishPlaying(player: AudioPlayer, entryId: AudioEntryId, stopReason: AudioPlayerStopReason,
                                     progress: Double, duration: Double) {}
    func audioPlayerUnexpectedError(player: AudioPlayer, error: AudioPlayerError) { self.error = "\(error)" }
    func audioPlayerDidCancel(player: AudioPlayer, queuedItems: [AudioEntryId]) {}
    func audioPlayerDidReadMetadata(player: AudioPlayer, metadata: [String: String]) {}
}

let args = CommandLine.arguments
let config = AudioPlayerConfiguration(
    flushQueueOnSeek: false, bufferSizeInSeconds: 30, secondsRequiredToStartPlaying: Double(args[4])!,
    gracePeriodAfterSeekInSeconds: 0.5, secondsRequiredToStartPlayingAfterBufferUnderrun: 5, enableLogs: false)
let watch = Watch()
let player = AudioPlayer(configuration: config)
player.volume = 0
player.delegate = watch
let start = Date()
player.play(url: URL(string: args[3])!)
let limit = 13.0
while watch.playing == nil, watch.error == nil, Date().timeIntervalSince(start) < limit {
    RunLoop.main.run(until: Date().addingTimeInterval(0.005))
}
let result: [String: Any] = [
    "label": args[1], "id": args[2],
    "start_s": watch.playing.map { $0.timeIntervalSince(start) as Any } ?? NSNull(),
    "error": watch.error as Any? ?? NSNull()]
player.stop()
print(String(data: try JSONSerialization.data(withJSONObject: result), encoding: .utf8)!)
exit(0)
