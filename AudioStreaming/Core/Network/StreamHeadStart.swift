//
//  StreamHeadStart.swift
//  AudioStreaming
//

import Foundation

/// Opens a station's connection before there is a player for it.
///
/// Setting up DNS, TCP and TLS takes a large part of the time to first audio, and
/// none of it needs an audio session or an audio engine. Whatever arrives early is
/// held here, in order, until `AudioPlayer.play(url:headStart:)` takes over the same
/// connection. Nothing is decoded and nothing can be heard before that.
public final class StreamHeadStart: @unchecked Sendable {
    public let url: URL
    let openedAt = DispatchTime.now()

    private let client: NetworkingClient
    private let lock = NSLock()
    private var stream: NetworkDataStream?

    /// - Parameter onFirstData: Called once, on a background queue, when the station
    ///   sends its first audio bytes, whether or not a player has taken over by then.
    public convenience init(url: URL, onFirstData: (@Sendable () -> Void)? = nil) {
        self.init(url: url, client: NetworkingClient(), onFirstData: onFirstData)
    }

    init(url: URL, client: NetworkingClient, onFirstData: (@Sendable () -> Void)? = nil) {
        self.url = url
        self.client = client
        let stream = client.stream(request: RemoteAudioSource.plainRequest(for: url))
        self.stream = stream
        stream.onFirstData = onFirstData
        stream.holdEvents().resume()
    }

    deinit {
        cancel()
    }

    /// Closes the connection, unless a player already took it over.
    public func cancel() {
        guard let stream = takeStream() else { return }
        stream.cancel()
        client.remove(task: stream)
    }

    /// Hands the open connection to a source. Nil when it was already taken,
    /// cancelled or has failed: the source then opens its own.
    func take() -> (stream: NetworkDataStream, client: NetworkingClient)? {
        guard let stream = takeStream() else { return nil }
        guard !stream.hasEnded else {
            stream.cancel()
            client.remove(task: stream)
            return nil
        }
        return (stream, client)
    }

    private func takeStream() -> NetworkDataStream? {
        lock.lock(); defer { lock.unlock() }
        defer { stream = nil }
        return stream
    }
}
