//
//  Created by Dimitrios Chatzieleftheriou on 11/11/2020.
//  Copyright © 2020 Decimal. All rights reserved.
//

import AVFoundation

protocol AudioEntryProviding {
    func provideAudioEntry(url: URL, httpMethod: String?, httpBody: Data?, headers: [String: String]) -> AudioEntry
    func provideAudioEntry(url: URL, headers: [String: String]) -> AudioEntry
    func provideAudioEntry(url: URL) -> AudioEntry
    func provideAudioEntry(url: URL, headStart: StreamHeadStart) -> AudioEntry
}

final class AudioEntryProvider: AudioEntryProviding {
    private let networkingClient: NetworkingClient
    private let underlyingQueue: DispatchQueue
    private let outputAudioFormat: AVAudioFormat
    private let bufferedSeconds: (() -> Double)?
    private let onConnectionReplaced: (() -> Void)?
    /// Set before the first entry is made.
    var onConnectionJoined: ((Int?) -> Void)?
    /// Applies to entries made from then on.
    var spacesOutReconnects = false

    init(networkingClient: NetworkingClient,
         underlyingQueue: DispatchQueue,
         outputAudioFormat: AVAudioFormat,
         bufferedSeconds: (() -> Double)? = nil,
         onConnectionReplaced: (() -> Void)? = nil)
    {
        self.bufferedSeconds = bufferedSeconds
        self.onConnectionReplaced = onConnectionReplaced
        self.networkingClient = networkingClient
        self.underlyingQueue = underlyingQueue
        self.outputAudioFormat = outputAudioFormat
    }

    func provideAudioEntry(url: URL, headers: [String: String]) -> AudioEntry {
        let source = self.source(for: url, httpMethod: nil, httpBody: nil, headers: headers)
        return AudioEntry(source: source,
                          entryId: AudioEntryId(id: url.absoluteString),
                          outputAudioFormat: outputAudioFormat)
    }
    
    func provideAudioEntry(url: URL, httpMethod: String?, httpBody: Data?, headers: [String: String]) -> AudioEntry {
        let source = self.source(for: url, httpMethod: httpMethod, httpBody: httpBody, headers: headers)
        return AudioEntry(source: source,
                          entryId: AudioEntryId(id: url.absoluteString),
                          outputAudioFormat: outputAudioFormat)
    }

    func provideAudioEntry(url: URL) -> AudioEntry {
        provideAudioEntry(url: url, headers: [:])
    }
    
    func provideAudioEntry(url: URL, headStart: StreamHeadStart) -> AudioEntry {
        let source = provideAudioSource(url: url, httpMethod: nil, httpBody: nil, headers: [:], headStart: headStart)
        return AudioEntry(source: source,
                          entryId: AudioEntryId(id: url.absoluteString),
                          outputAudioFormat: outputAudioFormat)
    }

    func provideAudioSource(url: URL, httpMethod: String?, httpBody: Data?, headers: [String: String],
                            headStart: StreamHeadStart? = nil) -> AudioStreamSource
    {
        let source = RemoteAudioSource(networking: networkingClient,
                                       url: url,
                                       httpMethod: httpMethod,
                                       httpBody: httpBody,
                                       underlyingQueue: underlyingQueue,
                                       httpHeaders: headers,
                                       headStart: headStart)
        source.bufferedSeconds = bufferedSeconds
        source.onConnectionReplaced = onConnectionReplaced
        source.onConnectionJoined = onConnectionJoined
        source.retrierTimeout.startsAtLongestWait = spacesOutReconnects
        return source
    }

    func provideFileAudioSource(url: URL) -> CoreAudioStreamSource {
        FileAudioSource(url: url, underlyingQueue: underlyingQueue)
    }

    func source(for url: URL, httpMethod: String?, httpBody: Data?, headers: [String: String]) -> CoreAudioStreamSource {
        guard !url.isFileURL else {
            return provideFileAudioSource(url: url)
        }
        return provideAudioSource(url: url, httpMethod: httpMethod, httpBody: httpBody, headers: headers)
    }
}
