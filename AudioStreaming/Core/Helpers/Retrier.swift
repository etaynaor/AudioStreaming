//
//  Created by Dimitrios Chatzieleftheriou on 13/11/2020.
//  Copyright © 2020 Decimal. All rights reserved.
//

import Foundation

/// Runs a closure after a wait that grows with every retry in a row.
///
/// The first wait is used twice, then it doubles up to the longest one:
/// 1, 1, 2, 4, 5, 5 seconds. Only `reset()` starts over, so that stopping one
/// wait to open a connection doesn't forget how many have failed before it.
final class Retrier {
    private let firstInterval: Int
    private let maxInterval: Int
    private let timeoutTimer: DispatchTimerSource

    /// The timer fires on its own queue.
    private let lock = NSLock()
    private var callback: (() -> Void)?
    private var retryCount = 0

    /// Uses the longest wait from the first retry on.
    var startsAtLongestWait = false

    /// - Parameters:
    ///   - firstInterval: Seconds to wait before the first retry.
    ///   - maxInterval: The most seconds to wait before a retry.
    ///   - underlyingQueue: The queue the closure is called on.
    init(firstInterval: Int, maxInterval: Int, underlyingQueue: DispatchQueue?) {
        self.firstInterval = firstInterval
        self.maxInterval = maxInterval
        timeoutTimer = DispatchTimerSource(queue: underlyingQueue)
    }

    /// Whether a retry is scheduled and has not run yet.
    var isWaiting: Bool {
        lock.lock(); defer { lock.unlock() }
        return callback != nil
    }

    /// Schedules the next retry, unless one is already scheduled.
    func retry(callback: @escaping () -> Void) {
        lock.lock(); defer { lock.unlock() }
        guard self.callback == nil else { return }
        let seconds = interval(forRetry: retryCount)
        retryCount += 1
        self.callback = callback
        timeoutTimer.suspend()
        timeoutTimer.schedule(interval: .seconds(seconds), repeats: false)
        timeoutTimer.add { [weak self] in self?.fire() }
        timeoutTimer.activate()
    }

    /// Drops the scheduled retry. The next one still waits longer.
    func cancel() {
        lock.lock(); defer { lock.unlock() }
        callback = nil
        timeoutTimer.removeHandler()
        timeoutTimer.suspend()
    }

    /// Makes the next retry wait as little as the first one. A scheduled retry stays.
    func reset() {
        lock.lock(); defer { lock.unlock() }
        retryCount = 0
    }

    func interval(forRetry retry: Int) -> Int {
        guard !startsAtLongestWait else { return maxInterval }
        var interval = firstInterval
        for _ in 1 ..< max(retry, 1) where interval < maxInterval {
            interval *= 2
        }
        return min(interval, maxInterval)
    }

    // MARK: - Private

    private func fire() {
        lock.lock()
        let callback = self.callback
        self.callback = nil
        lock.unlock()
        callback?()
    }
}
