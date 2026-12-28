package dev.piko.shared.memory

internal actual fun currentHeapUsageSnapshot(): HeapUsageSnapshot? {
    val rt = Runtime.getRuntime()
    val max = rt.maxMemory()
    if (max <= 0L || max == Long.MAX_VALUE) return null
    val used = (rt.totalMemory() - rt.freeMemory()).coerceAtLeast(0L)
    return HeapUsageSnapshot(usedBytes = used, maxBytes = max)
}
