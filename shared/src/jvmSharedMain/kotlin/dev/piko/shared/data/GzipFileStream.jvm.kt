package dev.piko.shared.data

import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.FileInputStream
import java.io.FileOutputStream
import java.util.zip.GZIPInputStream
import java.util.zip.GZIPOutputStream
import kotlinx.io.RawSink
import kotlinx.io.RawSource
import kotlinx.io.Source
import kotlinx.io.asSink
import kotlinx.io.asSource
import kotlinx.io.buffered
import kotlinx.io.files.Path

private const val GZIP_STREAM_BUFFER_BYTES = 64 * 1024

internal actual fun openGzipFileSource(path: Path): RawSource {
    val fileIn = FileInputStream(path.toString())
    return try {
        GZIPInputStream(BufferedInputStream(fileIn, GZIP_STREAM_BUFFER_BYTES), GZIP_STREAM_BUFFER_BYTES).asSource()
    } catch (failure: Throwable) {
        runCatching { fileIn.close() }
        throw failure
    }
}

internal actual fun openGzipFileSink(path: Path): RawSink {
    val fileOut = FileOutputStream(path.toString())
    return try {
        GZIPOutputStream(BufferedOutputStream(fileOut, GZIP_STREAM_BUFFER_BYTES), GZIP_STREAM_BUFFER_BYTES).asSink()
    } catch (failure: Throwable) {
        runCatching { fileOut.close() }
        throw failure
    }
}

/**
 * Single-open auto-decompressing source: opens the file once, peeks the first 2 bytes via
 * [BufferedInputStream.mark]/[BufferedInputStream.reset], and wraps the same stream in
 * [GZIPInputStream] if the RFC 1952 magic header (`0x1F 0x8B`) is present.
 */
internal actual fun openAutoDecompressFileSource(path: Path): Source {
    val fileIn = FileInputStream(path.toString())
    return try {
        val bufferedIn = BufferedInputStream(fileIn, GZIP_STREAM_BUFFER_BYTES)
        bufferedIn.mark(2)
        val b0 = bufferedIn.read()
        val b1 = if (b0 >= 0) bufferedIn.read() else -1
        bufferedIn.reset()
        val raw = if (b0 == 0x1F && b1 == 0x8B) {
            GZIPInputStream(bufferedIn, GZIP_STREAM_BUFFER_BYTES).asSource()
        } else {
            bufferedIn.asSource()
        }
        raw.buffered()
    } catch (failure: Throwable) {
        runCatching { fileIn.close() }
        throw failure
    }
}
