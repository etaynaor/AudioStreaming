//
//  Created by Dimitrios Chatzieleftheriou on 22/05/2020.
//  Copyright © 2020 Decimal. All rights reserved.
//

import Foundation

final class NetworkDataStream {
    typealias StreamResult = Result<Response, Error>
    typealias StreamCompletion = (_ event: NetworkDataStream.ResponseEvent) -> Void

    enum State {
        case initialised
        case resumed
        case suspended
        case cancelled
        case finished
    }

    struct Response {
        let response: HTTPURLResponse?
        let data: Data?
    }

    enum ResponseEvent {
        case stream(StreamResult)
        case complete(Completion)
        case response(HTTPURLResponse?)
    }

    struct Completion {
        let response: HTTPURLResponse?
        let error: Error?
    }

    private var streamCallback: StreamCompletion?

    /// Events that arrived before anyone listened. Only used after `holdEvents()`,
    /// and only touched on `underlyingQueue`.
    private var heldEvents: [ResponseEvent]?

    /// Set before `resume()`, then only touched on `underlyingQueue`.
    var onFirstData: (@Sendable () -> Void)?

    /// The serial queue for all internal async actions.
    private let underlyingQueue: DispatchQueue
    private let id: UUID

    private var state: State

    var isCancelled: Bool {
        state == .cancelled
    }

    /// the underlying task of the network request
    var task: URLSessionTask?

    var urlResponse: HTTPURLResponse? {
        task?.response as? HTTPURLResponse
    }

    init(id: UUID, underlyingQueue: DispatchQueue) {
        self.id = id
        self.underlyingQueue = underlyingQueue
        state = .initialised
    }

    func task(for request: URLRequest, using session: URLSession) -> URLSessionTask {
        let task = session.dataTask(with: request)
        self.task = task
        return task
    }

    @discardableResult
    func responseStream(completion: @escaping StreamCompletion) -> Self {
        streamCallback = completion
        return self
    }

    /// Keeps every event, in order, until `releaseHeldEvents(to:)`. Call before `resume()`.
    func holdEvents() -> Self {
        heldEvents = []
        return self
    }

    /// Delivers the held events and then everything that follows to `completion`.
    func releaseHeldEvents(to completion: @escaping StreamCompletion) {
        underlyingQueue.async { [weak self] in
            guard let self, !self.isCancelled else { return }
            let events = self.heldEvents ?? []
            self.heldEvents = nil
            self.streamCallback = completion
            for event in events {
                // A handler may cancel the stream, which drops the callback.
                self.streamCallback?(event)
            }
        }
    }

    /// Whether the connection is already over, for good or for bad.
    var hasEnded: Bool {
        guard !isCancelled, let task else { return true }
        return task.state == .completed || task.state == .canceling
    }

    @discardableResult
    func resume() -> Self {
        guard state.canBecome(.resumed) else { return self }
        state = .resumed
        task?.resume()
        return self
    }

    func cancel() {
        guard state.canBecome(.cancelled) else { return }
        state = .cancelled
        streamCallback = nil
        task?.cancel()
        task = nil
    }

    func suspend() {
        guard state.canBecome(.suspended) else { return }
        state = .suspended
        task?.suspend()
    }

    // MARK: Internal

    func didReceive(response: HTTPURLResponse?) {
        underlyingQueue.async { [weak self] in
            self?.deliver(.response(response))
        }
    }

    func didReceive(data: Data, response: HTTPURLResponse?) {
        underlyingQueue.async { [weak self] in
            guard let self else { return }
            self.onFirstData?()
            self.onFirstData = nil
            self.deliver(.stream(.success(Response(response: response, data: data))))
        }
    }

    func didComplete(with error: Error?, response: HTTPURLResponse?) {
        underlyingQueue.async { [weak self] in
            if let error {
                self?.deliver(.stream(.failure(error)))
            } else {
                self?.deliver(.complete(Completion(response: response, error: nil)))
            }
        }
    }

    /// Runs on `underlyingQueue`.
    private func deliver(_ event: ResponseEvent) {
        if heldEvents != nil {
            heldEvents?.append(event)
        } else {
            streamCallback?(event)
        }
    }
}

// MARK: Equatable & Hashable

extension NetworkDataStream: Equatable {
    static func == (lhs: NetworkDataStream, rhs: NetworkDataStream) -> Bool {
        lhs.id == rhs.id
    }
}

extension NetworkDataStream: Hashable {
    func hash(into hasher: inout Hasher) {
        hasher.combine(id)
    }
}

extension NetworkDataStream.State {
    func canBecome(_ state: NetworkDataStream.State) -> Bool {
        switch (self, state) {
        case (.initialised, _):
            return true
        case (_, .initialised),
             (.cancelled, _),
             (.finished, _):
            return false
        case (.resumed, .cancelled),
             (.resumed, .suspended),
             (.suspended, .resumed),
             (.suspended, .cancelled):
            return true
        case (.suspended, .suspended),
             (.resumed, .resumed):
            return false
        case (_, .finished):
            return true
        }
    }
}
