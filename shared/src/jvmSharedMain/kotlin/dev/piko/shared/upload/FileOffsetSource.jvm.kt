package dev.piko.shared.upload

import java.io.FileInputStream
import kotlinx.io.RawSource
import kotlinx.io.asSource
import kotlinx.io.files.Path

internal actual fun openRawSourceAtOffset(path: Path, offset: Long): RawSource {
    require(offset >= 0L) { "Upload offset must not be negative" }
    val input = FileInputStream(path.toString())
    return try {
        val fileSize = input.channel.size()
        require(offset <= fileSize) { "Upload offset $offset exceeds file size $fileSize" }
        if (offset > 0L) input.channel.position(offset)
        input.asSource()
    } catch (failure: Throwable) {
        runCatching { input.close() }
        throw failure
    }
}
