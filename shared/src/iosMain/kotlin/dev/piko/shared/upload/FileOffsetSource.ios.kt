package dev.piko.shared.upload

import kotlinx.io.RawSource
import kotlinx.io.files.Path

internal actual fun openRawSourceAtOffset(path: Path, offset: Long): RawSource =
    IosUploadFileAccess.openAt(path.toString(), offset)
