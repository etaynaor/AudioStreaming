//
//  Created by Dimitrios Chatzieleftheriou on 27/05/2020.
//  Copyright © 2020 Decimal. All rights reserved.
//

import AudioToolbox
import AVFoundation
import Foundation
import Network

enum RemoteAudioSourceError: Error {
    case mp4NotSeekable
}

public class RemoteAudioSource: AudioStreamSource {
    public weak var delegate: AudioStreamSourceDelegate?

    public var position: Int {
        return seekOffset + relativePosition
    }

    public var length: Int {
        guard let parsedHeader = parsedHeaderOutput else { return 0 }
        return parsedHeader.fileLength
    }

    private let url: URL
    private let httpMethod: String?
    private let httpBody: Data?
    private let networkingClient: NetworkingClient
    /// The connection whose audio is being decoded.
    private var streamRequest: NetworkDataStream?
    /// The client `streamRequest` belongs to.
    private var streamClient: NetworkingClient

    /// A connection opened before this source existed. Used for the first open only.
    private var headStart: StreamHeadStart?

    private var additionalRequestHeaders: [String: String]

    private var parsedHeaderOutput: HTTPHeaderParserOutput?
    private var relativePosition: Int
    private var seekOffset: Int
    private var supportsSeek: Bool
    private var pendingHTTPError: HTTPResponseDetails?

    var metadataStreamProcessor: MetadataStreamSource

    private var shouldTryParsingIcycastHeaders: Bool = false
    private let icycastHeadersProcessor: IcycastHeadersProcessor
    private static let maxErrorBodySnippetLength = 256

    public var audioFileHint: AudioFileTypeID {
        guard let output = parsedHeaderOutput, output.typeId != 0 else {
            return audioFileType(fileExtension: url.pathExtension)
        }
        return output.typeId
    }

    private let mp4Restructure: RemoteMp4Restructure

    public let underlyingQueue: DispatchQueue
    let streamOperationQueue: OperationQueue
    let netStatusService: NetStatusProvider
    var waitingForNetwork = false
    let retrierTimeout: Retrier

    /// Whether the current connection has delivered any audio bytes.
    private var receivedDataOnCurrentConnection = false
    /// When the current connection was opened.
    private var currentConnectionOpenedAt: DispatchTime?
    /// Reconnects in a row that happened on connections which died young.
    /// Bounds the immediate-reconnect path so a server that keeps dropping
    /// us falls back to the retrier's backoff (and, for clean ends, to EOF).
    private var rapidReconnectCount = 0

    /// A connection that lived at least this long counts as healthy, so its
    /// loss is reconnected immediately instead of after the retrier's delay.
    var healthyConnectionSeconds: Double = 10
    /// A connection that gave audio for at least this long was not a refusal, so
    /// the wait before the next retry starts over.
    var acceptedConnectionSeconds: Double = 3
    /// How many short-lived connections in a row may still be reconnected.
    var maxRapidReconnects = 3

    /// Set while the first open waits to learn what the server sends. MP4 needs
    /// its own handling; everything else keeps playing from that same request.
    private var awaitingContentType = false

    /// Makes a new connection go on where the old one stopped. Decoding queue only.
    private let joiner = LiveStreamJoiner()

    // MARK: Standby connection state, guarded by `connectionLock`

    /// Guards which connection feeds the decoder. Never held while waiting for
    /// another queue.
    private let connectionLock = NSRecursiveLock()
    private var isOpen = false
    private var isSuspended = false
    /// Audio has arrived at some point. The first open is never raced.
    private var hasDeliveredAudio = false
    private var lastDataAt = DispatchTime.now()
    private var gaps = DeliveryGaps()
    private var standby: StandbyConnection?
    /// Standby attempts in a row that did not take over, for backoff.
    private var standbyAttempts = 0
    private var nextStandbyAllowedAt = DispatchTime.now()
    private var lastStandbyOpenedAt = DispatchTime.now()
    /// The longest this station has taken from opening to first audio.
    private var slowestConnect = 0.0
    private var monitorTimer: DispatchSourceTimer?
    private var lastConnection: NetConnectionType?
    private var lostConnectivity = false

    var liveConnectionPolicy = LiveConnectionPolicy()
    /// Seconds of decoded audio left to play. `nil` when nobody can tell.
    var bufferedSeconds: (() -> Double)?
    /// Called on the decoding queue once a replacement connection has been placed:
    /// repeated bytes that were dropped, or `nil` when the audio doesn't line up.
    var onConnectionJoined: ((Int?) -> Void)? {
        didSet { joiner.onJoin = onConnectionJoined }
    }
    /// Called when a replacement connection delivers its first audio.
    var onConnectionReplaced: (() -> Void)?

    init(networking: NetworkingClient,
         metadataStreamSource: MetadataStreamSource,
         icycastHeadersProcessor: IcycastHeadersProcessor,
         netStatusProvider: NetStatusProvider,
         retrier: Retrier,
         url: URL,
         httpMethod: String?,
         httpBody: Data?,
         underlyingQueue: DispatchQueue,
         httpHeaders: [String: String],
         headStart: StreamHeadStart? = nil)
    {
        networkingClient = networking
        streamClient = networking
        self.headStart = headStart
        metadataStreamProcessor = metadataStreamSource
        self.url = url
        self.httpMethod = httpMethod
        self.httpBody = httpBody
        additionalRequestHeaders = httpHeaders
        relativePosition = 0
        seekOffset = 0
        supportsSeek = false
        netStatusService = netStatusProvider
        self.icycastHeadersProcessor = icycastHeadersProcessor
        self.underlyingQueue = underlyingQueue
        streamOperationQueue = OperationQueue()
        streamOperationQueue.underlyingQueue = underlyingQueue
        streamOperationQueue.maxConcurrentOperationCount = 1
        streamOperationQueue.isSuspended = true
        streamOperationQueue.name = "remote.audio.source.data.stream.queue"
        retrierTimeout = retrier
        mp4Restructure = RemoteMp4Restructure(url: url, networking: networkingClient)
        startNetworkService()
    }
    
    convenience init(networking: NetworkingClient,
                     url: URL,
                     httpMethod: String?,
                     httpBody: Data?,
                     underlyingQueue: DispatchQueue,
                     httpHeaders: [String: String],
                     headStart: StreamHeadStart? = nil)
    {
        let metadataParser = MetadataParser()
        let metadataProcessor = MetadataStreamProcessor(parser: metadataParser.eraseToAnyParser())
        let netStatusProvider = NetStatusService(network: NWPathMonitor())
        let icyheaderProcessor = IcycastHeadersProcessor()
        let retrierTimeout = Retrier(firstInterval: 1, maxInterval: 5, underlyingQueue: nil)
        self.init(networking: networking,
                  metadataStreamSource: metadataProcessor,
                  icycastHeadersProcessor: icyheaderProcessor,
                  netStatusProvider: netStatusProvider,
                  retrier: retrierTimeout,
                  url: url,
                  httpMethod: httpMethod,
                  httpBody: httpBody,
                  underlyingQueue: underlyingQueue,
                  httpHeaders: httpHeaders,
                  headStart: headStart)
    }

    convenience init(networking: NetworkingClient,
                     url: URL,
                     underlyingQueue: DispatchQueue,
                     httpHeaders: [String: String])
    {
        self.init(networking: networking,
                  url: url,
                  httpMethod: nil,
                  httpBody: nil,
                  underlyingQueue: underlyingQueue,
                  httpHeaders: httpHeaders)
    }

    convenience init(networking: NetworkingClient,
                     url: URL,
                     underlyingQueue: DispatchQueue)
    {
        self.init(networking: networking,
                  url: url,
                  underlyingQueue: underlyingQueue,
                  httpHeaders: [:])
    }

    deinit {
        monitorTimer?.cancel()
        standby?.cancel()
    }

    public func close() {
        connectionLock.lock(); defer { connectionLock.unlock() }
        isOpen = false
        stopMonitoring()
        discardStandby()
        retrierTimeout.cancel()
        streamOperationQueue.isSuspended = false
        streamOperationQueue.cancelAllOperations()
        if let streamTask = streamRequest {
            streamTask.cancel()
            streamClient.remove(task: streamTask)
        }
        streamRequest = nil
    }

    public func seek(at offset: Int) {
        close()

        relativePosition = 0
        seekOffset = offset

        if !supportsSeek, offset != relativePosition {
            return
        }

        mp4Restructure.clear()
        retrierTimeout.cancel()
        metadataStreamProcessor.reset()
        icycastHeadersProcessor.reset()
        shouldTryParsingIcycastHeaders = false

        addStreamOperation { [weak self] in self?.joiner.reset() }
        performOpen(seek: offset)
    }

    public func suspend() {
        connectionLock.lock(); defer { connectionLock.unlock() }
        isSuspended = true
        stopMonitoring()
        discardStandby()
        streamOperationQueue.isSuspended = true
    }

    public func resume() {
        connectionLock.lock(); defer { connectionLock.unlock() }
        isSuspended = false
        lastDataAt = .now()
        startMonitoringIfNeeded()
        streamOperationQueue.isSuspended = false
    }

    // MARK: Private

    private func startNetworkService() {
        netStatusService.start { [weak self] connection in
            guard let self = self else { return }
            self.networkingClient.networkQueue.async { [weak self] in
                self?.networkPathChanged(to: connection)
            }
            guard connection.isConnected else { return }
            self.underlyingQueue.async { [weak self] in
                guard let self = self, self.waitingForNetwork else { return }
                self.waitingForNetwork = false
                self.reconnect()
            }
        }
    }

    private func performOpen(seek seekOffset: Int) {
        if seekOffset == 0 {
            // Ask for the stream itself straight away. A separate request just to
            // read the headers costs a live station a second DNS lookup, TCP and
            // TLS setup before the first audio, because closing it drops the
            // connection.
            awaitingContentType = true
            if !openFromHeadStart() {
                doPerfomOpen(seek: 0)
            }
        } else {
            awaitingContentType = false
            if mp4Restructure.dataOptimized {
                let adjustedOffset = mp4Restructure.seekAdjusted(offset: seekOffset)
                doPerfomOpen(seek: adjustedOffset)
            } else {
                doPerfomOpen(seek: seekOffset)
            }
        }
    }

    /// Takes over the connection that was opened ahead of this source.
    /// - Returns: False when there is none, or it is no longer usable.
    private func openFromHeadStart() -> Bool {
        connectionLock.lock(); defer { connectionLock.unlock() }
        defer { headStart = nil }
        guard let headStart, headStart.url == url, let (stream, client) = headStart.take() else { return false }
        use(stream, from: client, openedAt: headStart.openedAt)
        stream.releaseHeldEvents(to: eventRouter(for: stream))
        startMonitoringIfNeeded()
        return true
    }

    private func doPerfomOpen(seek seekOffset: Int) {
        connectionLock.lock(); defer { connectionLock.unlock() }
        let urlRequest = buildUrlRequest(with: url, seekIfNeeded: seekOffset)
        let stream = networkingClient.stream(request: urlRequest)
        use(stream, from: networkingClient, openedAt: .now())
        listen(to: stream)
        startMonitoringIfNeeded()
    }

    /// Makes `stream` the connection whose audio is decoded. Call with `connectionLock` held.
    private func use(_ stream: NetworkDataStream, from client: NetworkingClient, openedAt: DispatchTime) {
        receivedDataOnCurrentConnection = false
        currentConnectionOpenedAt = openedAt
        lastDataAt = .now()
        isOpen = true
        metadataStreamProcessor.delegate = self
        streamClient = client
        streamRequest = stream
    }

    private func listen(to stream: NetworkDataStream) {
        stream.responseStream(completion: eventRouter(for: stream)).resume()
    }

    /// Routes the events of `stream` by the role it has when they arrive, so a
    /// standby connection can become the playing one without reopening.
    private func eventRouter(for stream: NetworkDataStream) -> NetworkDataStream.StreamCompletion {
        { [weak self, weak stream] event in
            guard let self, let stream else { return }
            self.connectionLock.lock(); defer { self.connectionLock.unlock() }
            if stream === self.streamRequest {
                self.handleResponse(event: event)
            } else if stream === self.standby?.stream {
                self.handleStandby(event: event)
            }
        }
    }

    private func initialRequest(completion: @escaping () -> Void) {
        let urlRequest = fetchUrlForPartialContent(with: url)
        let task: NetworkDataStream = networkingClient.stream(request: urlRequest)
        task.responseStream { [weak self] event in
            switch event {
            case let .response(urlResponse):
                self?.parseResponseHeader(response: urlResponse)
                task.cancel()
                completion()
            default:
                break
            }
        }.resume()
    }

    /// Drops the plain request and opens the MP4 the way it needs: find out
    /// whether the server can seek, then look for the `moov` atom.
    private func openMp4() {
        close()
        initialRequest { [weak self] in
            self?.handleMp4Files()
        }
    }

    private func handleMp4Files() {
        mp4Restructure.optimizeIfNeeded { [weak self] result in
            guard let self else { return }
            switch result {
            case let .success(value):
                if let value {
                    self.addStreamOperation {
                        let audioCount = self.processAudio(data: value.initialData)
                        self.relativePosition += audioCount
                    }
                    self.doPerfomOpen(seek: value.mdatOffset)
                } else {
                    self.doPerfomOpen(seek: 0)
                }
            case let .failure(failure):
                self.delegate?.errorOccurred(source: self, error: failure)
            }
        }
    }

    // MARK: - Network Handle Methods

    private func handleResponse(event: NetworkDataStream.ResponseEvent) {
        switch event {
        case let .response(urlResponse):
            parseResponseHeader(response: urlResponse)
            if awaitingContentType {
                awaitingContentType = false
                if pendingHTTPError == nil, parsedHeaderOutput?.isMp4 == true {
                    openMp4()
                    return
                }
            }
            streamOperationQueue.isSuspended = false
        case let .stream(.success(response)):
            handleSuccessfulStreamEvent(response: response)
        case let .stream(.failure(error)):
            handleFailedStreamEvent(error: error)
        case let .complete(event):
            if let error = event.error {
                delegate?.errorOccurred(source: self, error: error)
            } else if let pendingHTTPError {
                self.pendingHTTPError = nil
                delegate?.errorOccurred(source: self, error: NetworkError.serverError(pendingHTTPError))
            } else if isLiveStream, promoteStandby() {
                return
            } else if isLiveStream, canReconnectAfterConnectionEnded() {
                // A live stream has no end: the server or a middlebox closed the
                // connection (for example during a Wi-Fi to cellular handover).
                // Reopen it and keep playing the already decoded audio instead of
                // ending the entry, which would stop playback once the buffer drains.
                reconnectAfterConnectionLoss()
            } else {
                addCompletionOperation { [weak self] in
                    guard let self = self else { return }
                    self.delegate?.endOfFileOccurred(source: self)
                }
            }
        }
    }

    private func handleSuccessfulStreamEvent(response: NetworkDataStream.Response) {
        if let pendingHTTPError {
            let details = pendingHTTPError.appendingBodySnippet(
                extractTextBodySnippet(data: response.data, contentType: pendingHTTPError.contentType)
            )
            self.pendingHTTPError = nil
            close()
            delegate?.errorOccurred(source: self, error: NetworkError.serverError(details))
            return
        }

        guard let audioData = response.data else {
            delegate?.errorOccurred(source: self, error: NetworkError.missingData)
            return
        }
        if !audioData.isEmpty {
            noteAudioArrived()
        }
        addStreamOperation { [weak self] in
            guard let self = self else { return }
            if self.shouldTryParsingIcycastHeaders {
                let (header, extractedAudio) = self.icycastHeadersProcessor.process(data: audioData)
                if let header = header {
                    self.shouldTryParsingIcycastHeaders = false
                    let parser = IcycastHeaderParser()
                    self.parsedHeaderOutput = parser.parse(input: header)
                    if let metadataStep = self.parsedHeaderOutput?.metadataStep {
                        self.metadataStreamProcessor.metadataAvailable(step: metadataStep)
                    }
                }
                let audioCount = self.processAudio(data: extractedAudio)
                self.relativePosition += audioCount
                return
            }
            let audioCount = self.processAudio(data: audioData)
            self.relativePosition += audioCount
        }
    }

    private func handleFailedStreamEvent(error _: Error) {
        if promoteStandby() { return }
        if !netStatusService.isConnected {
            waitingForNetwork = true
            return
        }
        waitingForNetwork = false
        reconnectAfterConnectionLoss()
    }

    /// A stream without a known length and without byte-range support: an
    /// Icecast/Shoutcast style live broadcast rather than a finite file.
    private var isLiveStream: Bool {
        guard let header = parsedHeaderOutput else { return true }
        return header.fileLength <= 0 && !supportsSeek && !header.isMp4
    }

    private var currentConnectionWasHealthy: Bool {
        currentConnectionGaveAudio(forAtLeast: healthyConnectionSeconds)
    }

    private func currentConnectionGaveAudio(forAtLeast seconds: Double) -> Bool {
        guard receivedDataOnCurrentConnection, let openedAt = currentConnectionOpenedAt else { return false }
        return openedAt.secondsUntilNow >= seconds
    }

    private func canReconnectAfterConnectionEnded() -> Bool {
        guard receivedDataOnCurrentConnection else { return false }
        return currentConnectionWasHealthy || rapidReconnectCount < maxRapidReconnects
    }

    /// Reopens the stream after the connection failed or a live stream ended.
    ///
    /// A connection that had been delivering audio for a while is reopened at
    /// once: decoded audio is still playing, and every moment spent waiting eats
    /// into that cushion. Short-lived connections use the retrier's backoff, which
    /// keeps growing while the server refuses or closes at once.
    private func reconnectAfterConnectionLoss() {
        if currentConnectionGaveAudio(forAtLeast: min(acceptedConnectionSeconds, healthyConnectionSeconds)) {
            retrierTimeout.reset()
        }
        if currentConnectionWasHealthy {
            rapidReconnectCount = 0
            retrierTimeout.cancel()
            reconnect()
        } else if receivedDataOnCurrentConnection, rapidReconnectCount < maxRapidReconnects {
            rapidReconnectCount += 1
            retrierTimeout.cancel()
            reconnect()
        } else {
            retryOnError()
        }
    }

    /// Opens a fresh connection for the same source.
    ///
    /// When the response headers are already known for a plain (non-MP4)
    /// stream from the start, it reopens without looking for MP4 again.
    private func reconnect() {
        let offset = supportsSeek ? position : 0
        guard offset == 0, let header = parsedHeaderOutput, !header.isMp4 else {
            seek(at: offset)
            return
        }
        close()
        relativePosition = 0
        seekOffset = 0
        pendingHTTPError = nil
        metadataStreamProcessor.reset()
        icycastHeadersProcessor.reset()
        shouldTryParsingIcycastHeaders = false
        addStreamOperation { [weak self] in self?.joiner.connectionReplaced() }
        doPerfomOpen(seek: 0)
    }

    /// Processing audio data, extracting metadata if needed.
    /// - Parameter data: The audio to be processed
    /// - Returns: An `Int` value representing the amount of audio data bytes.
    private func processAudio(data: Data) -> Int {
        var audio = data
        if metadataStreamProcessor.canProcessMetadata {
            audio = metadataStreamProcessor.processMetadata(data: data)
        }
        if isLiveStream {
            audio = joiner.process(audio)
        }
        if !audio.isEmpty {
            delegate?.dataAvailable(source: self, data: audio)
        }
        return audio.count
    }

    private func parseResponseHeader(response: HTTPURLResponse?) {
        guard let response = response else { return }
        let httpStatusCode = response.statusCode
        let parser = HTTPHeaderParser()
        parsedHeaderOutput = parser.parse(input: response)

        if parsedHeaderOutput == nil {
            shouldTryParsingIcycastHeaders = true
            checkHTTP(response: response)
            return
        }

        if httpStatusCode == 206 {
            supportsSeek = true
        } else if let acceptRanges = parser.value(forHTTPHeaderField: HeaderField.acceptRanges, in: response) {
            supportsSeek = acceptRanges != "none"
        }

        // check to see if we have metadata to process
        if let metadataStep = parsedHeaderOutput?.metadataStep {
            metadataStreamProcessor.metadataAvailable(step: metadataStep)
        }
        checkHTTP(response: response)
    }

    private func checkHTTP(response: HTTPURLResponse) {
        let statusCode = response.statusCode
        // check for error
        if statusCode == 416 { // range not satisfied error
            if length >= 0 { seekOffset = length }
            delegate?.endOfFileOccurred(source: self)
        } else if statusCode >= 300 {
            pendingHTTPError = .init(response: response)
        }
    }

    private func extractTextBodySnippet(data: Data?, contentType: String?) -> String? {
        guard let data, !data.isEmpty else { return nil }
        guard isTextualContentType(contentType) else { return nil }

        let prefixData = data.prefix(Self.maxErrorBodySnippetLength)
        let decoded = String(data: prefixData, encoding: .utf8)
            ?? String(data: prefixData, encoding: .isoLatin1)
        guard let decoded else { return nil }

        let normalized = decoded
            .replacingOccurrences(of: "\n", with: " ")
            .replacingOccurrences(of: "\r", with: " ")
            .split(whereSeparator: \.isWhitespace)
            .joined(separator: " ")

        return normalized.isEmpty ? nil : normalized
    }

    private func isTextualContentType(_ contentType: String?) -> Bool {
        guard let contentType = contentType?.lowercased() else { return false }
        return contentType.hasPrefix("text/")
            || contentType.contains("json")
            || contentType.contains("xml")
            || contentType.contains("javascript")
    }

    /// The first request for a stream: from the start, no extra headers.
    static func plainRequest(for url: URL) -> URLRequest {
        var urlRequest = URLRequest(url: url)
        urlRequest.networkServiceType = .avStreaming
        urlRequest.cachePolicy = .reloadIgnoringLocalCacheData
        urlRequest.timeoutInterval = 60
        urlRequest.addValue("*/*", forHTTPHeaderField: "Accept")
        urlRequest.addValue("1", forHTTPHeaderField: "Icy-MetaData")
        urlRequest.addValue("identity", forHTTPHeaderField: "Accept-Encoding")
        return urlRequest
    }

    private func buildUrlRequest(with url: URL, seekIfNeeded seekOffset: Int) -> URLRequest {
        var urlRequest = Self.plainRequest(for: url)
        urlRequest.httpMethod = httpMethod
        urlRequest.httpBody = httpBody

        for header in additionalRequestHeaders {
            urlRequest.addValue(header.value, forHTTPHeaderField: header.key)
        }

        if supportsSeek, seekOffset > 0 {
            urlRequest.addValue("bytes=\(seekOffset)-", forHTTPHeaderField: "Range")
        }
        return urlRequest
    }

    private func fetchUrlForPartialContent(with url: URL) -> URLRequest {
        var urlRequest = URLRequest(url: url)
        urlRequest.networkServiceType = .avStreaming
        urlRequest.cachePolicy = .reloadIgnoringLocalCacheData
        urlRequest.timeoutInterval = 60
        urlRequest.httpMethod = httpMethod
        urlRequest.httpBody = httpBody

        for header in additionalRequestHeaders {
            urlRequest.addValue(header.value, forHTTPHeaderField: header.key)
        }
        urlRequest.addValue("*/*", forHTTPHeaderField: "Accept")
        urlRequest.addValue("1", forHTTPHeaderField: "Icy-MetaData")
        urlRequest.addValue("identity", forHTTPHeaderField: "Accept-Encoding")
        urlRequest.addValue("bytes=0-1", forHTTPHeaderField: "Range")
        return urlRequest
    }

    private func retryOnError() {
        retrierTimeout.retry { [weak self] in
            guard let self = self else { return }
            self.underlyingQueue.async { [weak self] in
                guard let self, self.isStillOpen, !self.promoteStandby() else { return }
                self.reconnect()
            }
        }
    }

    /// False once the source was closed while a retry was on its way.
    private var isStillOpen: Bool {
        connectionLock.lock(); defer { connectionLock.unlock() }
        return isOpen
    }

    // MARK: - Standby connection

    // A phone that leaves Wi-Fi often gets no error: the old connection just goes
    // quiet, and would only time out after a minute. When a live stream goes quiet,
    // or the network path changes, a second connection is opened while the decoded
    // audio keeps playing. It takes over only if the first one doesn't come back.

    private func startMonitoringIfNeeded() {
        guard monitorTimer == nil, isOpen, !isSuspended, hasDeliveredAudio else { return }
        let interval = liveConnectionPolicy.checkInterval
        let timer = DispatchSource.makeTimerSource(queue: networkingClient.networkQueue)
        timer.schedule(deadline: .now() + interval, repeating: interval, leeway: .milliseconds(50))
        timer.setEventHandler { [weak self] in self?.checkLiveConnection() }
        monitorTimer = timer
        timer.resume()
    }

    private func stopMonitoring() {
        monitorTimer?.cancel()
        monitorTimer = nil
    }

    private var canUseStandby: Bool {
        isOpen && !isSuspended && hasDeliveredAudio && !waitingForNetwork && isLiveStream
    }

    private func noteAudioArrived() {
        let isReplacement = hasDeliveredAudio && !receivedDataOnCurrentConnection
        if receivedDataOnCurrentConnection {
            gaps.record(lastDataAt.secondsUntilNow)
        } else if let openedAt = currentConnectionOpenedAt {
            slowestConnect = max(slowestConnect, openedAt.secondsUntilNow)
        }
        if standby == nil, standbyAttempts > 0, lastStandbyOpenedAt.secondsUntilNow > liveConnectionPolicy.calmSeconds {
            standbyAttempts = 0
        }
        receivedDataOnCurrentConnection = true
        hasDeliveredAudio = true
        lastDataAt = .now()
        if standby?.reason == .stalled {
            // It was only a pause in delivery.
            discardStandby()
        }
        if isReplacement { onConnectionReplaced?() }
        startMonitoringIfNeeded()
    }

    private func networkPathChanged(to connection: NetConnectionType) {
        connectionLock.lock(); defer { connectionLock.unlock() }
        guard connection.isConnected else {
            lostConnectivity = true
            return
        }
        let previous = lastConnection
        let wasLost = lostConnectivity
        lastConnection = connection
        lostConnectivity = false
        if wasLost || (previous != nil && previous != connection) {
            // Earlier failures say nothing about the new path.
            retrierTimeout.reset()
            if retrierTimeout.isWaiting {
                retrierTimeout.cancel()
                discardStandby()
                underlyingQueue.async { [weak self] in
                    guard let self, self.isStillOpen else { return }
                    self.reconnect()
                }
                return
            }
        }
        // Joining Wi-Fi leaves the mobile connection working, so nothing to replace.
        var joinedWifi = false
        if case .wifi = connection { joinedWifi = true }
        guard wasLost || (previous != nil && previous != connection && !joinedWifi) else { return }
        standbyAttempts = 0
        discardStandby()
        openStandby(reason: .pathChanged)
    }

    private func checkLiveConnection() {
        connectionLock.lock(); defer { connectionLock.unlock() }
        guard canUseStandby else { return }
        let policy = liveConnectionPolicy
        let silence = lastDataAt.secondsUntilNow

        if let standby {
            let age = standby.openedAt.secondsUntilNow
            if standby.hasAudio {
                if shouldAdoptStandby(silence: silence) {
                    promoteStandby()
                } else if standby.heldBytes > policy.maxHeldBytes
                    || (age > policy.pathChangeTrialSeconds && silence < policy.takeoverSilenceSeconds)
                {
                    // The old connection survived the path change.
                    standbyAttempts = 0
                    discardStandby()
                }
            } else if age > policy.connectTimeout(attempt: standbyAttempts, slowestConnect: slowestConnect) {
                let reason = standby.reason
                discardStandby()
                openStandby(reason: reason)
            }
            return
        }

        // While a retry waits there is no connection to replace, and a second one
        // would only ask the same server sooner.
        guard !retrierTimeout.isWaiting, DispatchTime.now() >= nextStandbyAllowedAt else { return }
        let buffered = bufferedSeconds?() ?? 0
        let isDue: Bool
        if !receivedDataOnCurrentConnection {
            isDue = silence > policy.connectTimeout(attempt: 0, slowestConnect: slowestConnect)
        } else if bufferedSeconds != nil, buffered < policy.lowBufferSeconds {
            // About to run dry: a pause that is normal for the station no longer counts.
            isDue = silence > policy.minimumStallSeconds
        } else {
            isDue = silence > policy.stallSeconds(typicalGap: gaps.typical) && buffered < policy.comfortableBufferSeconds
        }
        if isDue { openStandby(reason: .stalled) }
    }

    private func shouldAdoptStandby(silence: Double) -> Bool {
        guard let standby, standby.hasAudio else { return false }
        guard receivedDataOnCurrentConnection else { return true }
        // Taking over earlier would gain nothing: the decoded audio is still
        // playing, and a station that delivers in bursts is about to go on.
        let policy = liveConnectionPolicy
        if let bufferedSeconds { return bufferedSeconds() < policy.lowBufferSeconds }
        return silence >= max(policy.takeoverSilenceSeconds, gaps.typical * policy.gapMargin)
    }

    private func openStandby(reason: StandbyConnection.Reason) {
        guard canUseStandby, standby == nil, netStatusService.isConnected else { return }
        standbyAttempts += 1
        lastStandbyOpenedAt = .now()
        // A separate session: HTTP/2 would otherwise send this request down the
        // very connection that went quiet.
        let client = NetworkingClient(configuration: networkingClient.session.configuration,
                                      networkQueue: networkingClient.networkQueue)
        let stream = client.stream(request: buildUrlRequest(with: url, seekIfNeeded: 0))
        standby = StandbyConnection(client: client, stream: stream, reason: reason)
        listen(to: stream)
    }

    private func discardStandby() {
        guard let standby else { return }
        self.standby = nil
        standby.cancel()
        nextStandbyAllowedAt = .now() + liveConnectionPolicy.retryDelay(attempt: standbyAttempts)
    }

    private func handleStandby(event: NetworkDataStream.ResponseEvent) {
        guard let standby else { return }
        switch event {
        case let .response(response):
            guard let response, response.statusCode < 300, matchesCurrentFormat(response) else {
                discardStandby()
                return
            }
            standby.response = response
        case let .stream(.success(chunk)):
            guard let data = chunk.data, !data.isEmpty else { return }
            standby.hold(data)
            if shouldAdoptStandby(silence: lastDataAt.secondsUntilNow) { promoteStandby() }
        case .stream(.failure), .complete:
            discardStandby()
        }
    }

    private func matchesCurrentFormat(_ response: HTTPURLResponse) -> Bool {
        guard let current = parsedHeaderOutput,
              let new = HTTPHeaderParser().parse(input: response) else { return true }
        return current.typeId == new.typeId
    }

    /// Makes the standby connection the playing one. Whatever it already received
    /// is decoded first. Returns false when there is no standby.
    @discardableResult
    private func promoteStandby() -> Bool {
        connectionLock.lock(); defer { connectionLock.unlock() }
        guard isOpen, let standby else { return false }
        if standby.hasAudio { retrierTimeout.reset() }
        self.standby = nil
        standbyAttempts = 0
        nextStandbyAllowedAt = .now()
        retrierTimeout.cancel()
        if let old = streamRequest {
            old.cancel()
            streamClient.remove(task: old)
        }
        streamRequest = standby.stream
        streamClient = standby.client
        currentConnectionOpenedAt = standby.openedAt
        lastDataAt = .now()
        receivedDataOnCurrentConnection = false
        rapidReconnectCount = 0
        pendingHTTPError = nil

        streamOperationQueue.cancelAllOperations()
        streamOperationQueue.isSuspended = false
        let response = standby.response
        // On the decoding queue, so the old connection's last bytes are done with
        // before the metadata position starts over.
        addStreamOperation { [weak self] in
            guard let self else { return }
            self.relativePosition = 0
            self.seekOffset = 0
            self.joiner.connectionReplaced()
            self.metadataStreamProcessor.reset()
            self.icycastHeadersProcessor.reset()
            self.shouldTryParsingIcycastHeaders = false
            guard let response else { return }
            if let header = HTTPHeaderParser().parse(input: response) {
                self.metadataStreamProcessor.metadataAvailable(step: header.metadataStep)
            } else {
                self.shouldTryParsingIcycastHeaders = true
            }
        }
        for data in standby.held {
            handleSuccessfulStreamEvent(response: .init(response: response, data: data))
        }
        return true
    }

    // MARK: - Network Stream Operation Queue

    /// Schedules the given block on the stream operation queue
    ///
    /// - Parameter block: A closure to be executed
    private func addStreamOperation(_ block: @escaping () -> Void) {
        let operation = BlockOperation(block: block)
        operation.qualityOfService = .userInitiated
        streamOperationQueue.addOperation(operation)
    }

    /// Schedules the given block on the stream operation queue as a completion
    ///
    /// - Parameter block: A closure to be executed
    private func addCompletionOperation(_ block: @escaping () -> Void) {
        let operation = BlockOperation(block: block)
        operation.queuePriority = .veryLow
        streamOperationQueue.addOperation(operation)
    }
}

extension RemoteAudioSource: MetadataStreamSourceDelegate {
    func didReceiveMetadata(metadata: Result<[String: String], MetadataParsingError>) {
        guard case let .success(data) = metadata else { return }
        delegate?.metadataReceived(data: data)
    }
}
