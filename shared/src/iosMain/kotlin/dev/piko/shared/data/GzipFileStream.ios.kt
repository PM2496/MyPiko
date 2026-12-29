@file:OptIn(kotlinx.cinterop.ExperimentalForeignApi::class)

package dev.piko.shared.data

import kotlinx.cinterop.IntVar
import kotlinx.cinterop.addressOf
import kotlinx.cinterop.alloc
import kotlinx.cinterop.memScoped
import kotlinx.cinterop.ptr
import kotlinx.cinterop.toKString
import kotlinx.cinterop.usePinned
import kotlinx.cinterop.value
import kotlinx.io.Buffer
import kotlinx.io.IOException
import kotlinx.io.RawSink
import kotlinx.io.RawSource
import kotlinx.io.Source
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readTo
import platform.zlib.Z_OK
import platform.zlib.Z_STREAM_END
import platform.zlib.gzFile
import platform.zlib.gzbuffer
import platform.zlib.gzclose
import platform.zlib.gzerror
import platform.zlib.gzopen
import platform.zlib.gzread
import platform.zlib.gzwrite

private const val IOS_GZIP_BUFFER_BYTES = 64 * 1024

internal actual fun openGzipFileSource(path: Path): RawSource {
    val handle = gzopen(path.toString(), "rb")
        ?: throw IOException("Unable to open GZIP file for reading: $path")
    return try {
        gzbuffer(handle, IOS_GZIP_BUFFER_BYTES.toUInt())
        IosGzipRawSource(handle)
    } catch (failure: Throwable) {
        runCatching { gzclose(handle) }
        throw failure
    }
}

internal actual fun openGzipFileSink(path: Path): RawSink {
    val handle = gzopen(path.toString(), "wb")
        ?: throw IOException("Unable to open GZIP file for writing: $path")
    return try {
        gzbuffer(handle, IOS_GZIP_BUFFER_BYTES.toUInt())
        IosGzipRawSink(handle)
    } catch (failure: Throwable) {
        runCatching { gzclose(handle) }
        throw failure
    }
}

internal actual fun openAutoDecompressFileSource(path: Path): Source {
    val gzip = SystemFileSystem.source(path).buffered().use { src ->
        if (!src.request(2L)) return@use false
        val b0 = src.readByte().toInt() and 0xFF
        val b1 = src.readByte().toInt() and 0xFF
        b0 == 0x1F && b1 == 0x8B
    }
    return if (gzip) openGzipFileSource(path).buffered() else SystemFileSystem.source(path).buffered()
}

private class IosGzipRawSource(private var handle: gzFile?) : RawSource {
    private val scratch = ByteArray(IOS_GZIP_BUFFER_BYTES)

    override fun readAtMostTo(sink: Buffer, byteCount: Long): Long {
        if (byteCount <= 0L) return 0L
        val gz = handle ?: throw IOException("GZIP source is closed")
        val toRead = minOf(byteCount, scratch.size.toLong()).toInt()
        val read = scratch.usePinned { pinned ->
            gzread(gz, pinned.addressOf(0), toRead.toUInt())
        }
        if (read < 0) {
            throw IOException("GZIP read error: ${lastGzError(gz).second}")
        }
        if (read == 0) {
            val (errCode, errText) = lastGzError(gz)
            if (errCode != Z_OK && errCode != Z_STREAM_END) {
                throw IOException("GZIP premature EOF / stream error: $errText")
            }
            return -1L
        }
        sink.write(scratch, 0, read)
        return read.toLong()
    }

    override fun close() {
        val gz = handle ?: return
        handle = null
        val status = gzclose(gz)
        if (status != Z_OK) {
            throw IOException("GZIP close failed (status=$status)")
        }
    }
}

private class IosGzipRawSink(private var handle: gzFile?) : RawSink {
    private val scratch = ByteArray(IOS_GZIP_BUFFER_BYTES)

    override fun write(source: Buffer, byteCount: Long) {
        if (byteCount <= 0L) return
        val gz = handle ?: throw IOException("GZIP sink is closed")
        var remaining = byteCount
        while (remaining > 0L) {
            val chunk = minOf(remaining, scratch.size.toLong()).toInt()
            source.readTo(scratch, 0, chunk)
            val written = scratch.usePinned { pinned ->
                gzwrite(gz, pinned.addressOf(0), chunk.toUInt())
            }
            if (written != chunk) {
                throw IOException("GZIP write error: ${lastGzError(gz).second}")
            }
            remaining -= chunk.toLong()
        }
    }

    override fun flush() {
        if (handle == null) throw IOException("GZIP sink is closed")
    }

    override fun close() {
        val gz = handle ?: return
        handle = null
        val status = gzclose(gz)
        if (status != Z_OK) {
            throw IOException("GZIP close failed (status=$status)")
        }
    }
}

private fun lastGzError(handle: gzFile): Pair<Int, String> = memScoped {
    val errNum = alloc<IntVar>()
    val msg = gzerror(handle, errNum.ptr)?.toKString() ?: "unknown"
    errNum.value to "$msg (code=${errNum.value})"
}
