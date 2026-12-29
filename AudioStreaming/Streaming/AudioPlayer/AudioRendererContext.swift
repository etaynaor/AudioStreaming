//
//  Created by Dimitrios Chatzieleftheriou on 10/06/2020.
//  Copyright © 2020 Decimal. All rights reserved.
//

import AVFoundation
import CoreAudio

var maxFramesPerSlice: AVAudioFrameCount = 8192

final class AudioRendererContext {
    let waiting = Atomic<Bool>(false)

    let lock = UnfairLock()

    let bufferContext: BufferContext

    let audioBuffer: AudioBuffer
    let inOutAudioBufferList: UnsafeMutablePointer<AudioBufferList>

    let packetsSemaphore = DispatchSemaphore(value: 0)

    let framesRequiredToStartPlaying: Double
    let framesRequiredAfterRebuffering: Double
    let framesRequiredForDataAfterSeekPlaying: Double

    let waitingForDataAfterSeekFrameCount = Atomic<Int32>(0)

    private let configuration: AudioPlayerConfiguration
    private let sampleRate: Double
    /// Until this uptime, a rebuffer counts as a restart on a new connection.
    private let quickResumeUntil = Atomic<UInt64>(0)
    private static let quickResumeNanoseconds: UInt64 = 15_000_000_000

    init(configuration: AudioPlayerConfiguration, outputAudioFormat: AVAudioFormat) {
        self.configuration = configuration

        let canonicalStream = outputAudioFormat.basicStreamDescription

        sampleRate = Double(canonicalStream.mSampleRate)
        framesRequiredToStartPlaying = Double(canonicalStream.mSampleRate) * Double(configuration.secondsRequiredToStartPlaying)
        framesRequiredAfterRebuffering = Double(canonicalStream.mSampleRate) * Double(configuration.secondsRequiredToStartPlayingAfterBufferUnderrun)
        framesRequiredForDataAfterSeekPlaying = Double(canonicalStream.mSampleRate) * Double(configuration.gracePeriodAfterSeekInSeconds)

        let dataByteSize = Int(canonicalStream.mSampleRate * configuration.bufferSizeInSeconds) * Int(canonicalStream.mBytesPerFrame)
        inOutAudioBufferList = allocateBufferList(dataByteSize: dataByteSize)

        audioBuffer = inOutAudioBufferList[0].mBuffers

        let bufferTotalFrameCount = UInt32(dataByteSize) / canonicalStream.mBytesPerFrame

        bufferContext = BufferContext(sizeInBytes: canonicalStream.mBytesPerFrame,
                                      totalFrameCount: bufferTotalFrameCount)
    }

    func fillSilenceAudioBuffer() {
        let count = Int(bufferContext.totalFrameCount * bufferContext.sizeInBytes)
        memset(audioBuffer.mData, 0, count)
    }

    var bufferedSeconds: Double {
        lock.lock(); defer { lock.unlock() }
        return Double(bufferContext.frameUsedCount) / sampleRate
    }

    /// A new connection took over from one that was lost.
    func noteConnectionReplaced() {
        quickResumeUntil.write { $0 = DispatchTime.now().uptimeNanoseconds + Self.quickResumeNanoseconds }
    }

    /// Audio needed to resume after running dry. A station that ran dry on a
    /// working connection needs a reserve. When the connection itself was
    /// replaced, the new one resumes with what a fresh start needs.
    var framesRequiredToResume: Double {
        DispatchTime.now().uptimeNanoseconds < quickResumeUntil.value
            ? min(framesRequiredToStartPlaying, framesRequiredAfterRebuffering)
            : framesRequiredAfterRebuffering
    }

    /// Deallocates buffer resources
    func clean() {
        inOutAudioBufferList.deallocate()
        audioBuffer.mData?.deallocate()
    }

    /// Resets the `BufferContext`
    func resetBuffers() {
        lock.lock(); defer { lock.unlock() }
        bufferContext.frameStartIndex = 0
        bufferContext.frameUsedCount = 0
    }
}

/// Allocates a buffer list
///
/// - parameter dataByteSize: An `Int` value indicating the size that the buffer will hold
/// - Returns: An `UnsafeMutablePointer<AudioBufferList>` object
private func allocateBufferList(dataByteSize: Int) -> UnsafeMutablePointer<AudioBufferList> {
    let _bufferList = AudioBufferList.allocate(maximumBuffers: 1)

    _bufferList[0].mDataByteSize = UInt32(dataByteSize)
    let alignment = MemoryLayout<UInt8>.alignment
    let mData = UnsafeMutableRawPointer.allocate(byteCount: dataByteSize, alignment: alignment)
    _bufferList[0].mData = mData
    _bufferList[0].mNumberChannels = 2

    return _bufferList.unsafeMutablePointer
}
