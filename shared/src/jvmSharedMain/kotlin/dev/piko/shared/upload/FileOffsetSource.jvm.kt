package dev.piko.shared.upload

import java.io.FileInputStream
import kotlinx.io.RawSource
import kotlinx.io.asSource
import kotlinx.io.files.Path

internal actual fun openRawSourceAtOffset(path: Path, offset: Long): RawSource {
    require(offset >= 0L) { "Upload offset must not be negative" }
    val input = FileInputStream(path.toString())
    try {
        if (offset > 0L) input.channel.position(offset)
    } catch (failure: Throwable) {
        runCatching { input.close() }
        throw failure
    }
    return input.asSource()
}
