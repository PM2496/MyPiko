package dev.piko.shared.data

import kotlinx.io.RawSink
import kotlinx.io.RawSource
import kotlinx.io.Source
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem

/** Opens a streaming GZIP reader over the file at [path] operating in O(1) heap. */
internal expect fun openGzipFileSource(path: Path): RawSource

/** Opens a streaming GZIP writer to the file at [path] operating in O(1) heap. */
internal expect fun openGzipFileSink(path: Path): RawSink

/**
 * Opens [path] for streaming reads, transparently decompressing if the stream begins with the
 * RFC 1952 GZIP magic header (`0x1F 0x8B`) and reading raw UTF-8 bytes otherwise.
 * On JVM/Android this peeks magic bytes on the same open stream without reopening the file.
 */
internal expect fun openAutoDecompressFileSource(path: Path): Source

/**
 * Checks whether the file at [path] begins with the RFC 1952 GZIP magic header (`0x1F 0x8B`).
 * Returns `false` if the file does not exist or has fewer than 2 bytes.
 */
internal fun isGzipFile(path: Path): Boolean = runCatching {
    SystemFileSystem.source(path).buffered().use { src ->
        if (!src.request(2L)) return@use false
        val b0 = src.readByte().toInt() and 0xFF
        val b1 = src.readByte().toInt() and 0xFF
        b0 == 0x1F && b1 == 0x8B
    }
}.getOrDefault(false)
