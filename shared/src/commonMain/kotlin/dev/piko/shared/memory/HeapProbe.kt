package dev.piko.shared.memory

internal data class HeapUsageSnapshot(
    val usedBytes: Long,
    val maxBytes: Long,
) {
    val usedMiB: Long get() = usedBytes / (1024L * 1024L)
    val maxMiB: Long get() = maxBytes / (1024L * 1024L)
    val availableBytes: Long get() = (maxBytes - usedBytes).coerceAtLeast(0L)

    fun formatMiB(): String = "${usedMiB}/${maxMiB}MiB"
}

internal expect fun currentHeapUsageSnapshot(): HeapUsageSnapshot?
