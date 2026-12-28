package dev.piko.shared.upload

import kotlinx.io.RawSource
import kotlinx.io.files.Path

/** Opens a regular file at [path] already positioned at [offset] in O(1) without scanning preceding bytes. */
internal expect fun openRawSourceAtOffset(path: Path, offset: Long): RawSource
