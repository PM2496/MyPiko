package dev.piko.shared.data

import io.github.nihildigit.pikpak.PikPakHash
import kotlinx.io.Buffer
import kotlinx.io.RawSource
import kotlinx.io.Sink
import kotlinx.io.Source
import kotlinx.io.buffered
import kotlinx.io.readString
import kotlinx.io.writeString
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.builtins.serializer

internal data class ParsedCheckpointHeader(
    val schema: Int,
    val logicalClock: Long,
    val actorId: String,
    val createdAt: Long,
    val coveredBatchIds: List<String>,
    val leafBatchIds: List<String>,
    val digest: String,
    val nodeCount: Int,
)

/**
 * Streaming UTF-8 JSON parser and digest calculator for [VaultCheckpointSnapshot].
 *
 * Avoids converting multi-hundred-megabyte snapshot payloads into whole-file [String]s or
 * holding millions of [VaultCheckpointNode] instances in Java heap simultaneously, while staying
 * 100% byte-for-byte wire-compatible with v1.8.0 snapshot JSON and [PikPakHash] digests.
 */
internal object VaultSnapshotStreaming {
    private val stringListSerializer = ListSerializer(String.serializer())
    private val nodeSerializer = VaultCheckpointNode.serializer()

    /**
     * Streams a JSON-encoded [VaultCheckpointSnapshot] from UTF-8 [bytes], delivering each decoded
     * [VaultCheckpointNode] to [onNode] one by one and returning the parsed header metadata.
     * Returns `null` if the payload is malformed or missing required fields.
     */
    fun parseSnapshotBytes(
        bytes: ByteArray,
        onNode: (VaultCheckpointNode) -> Unit,
    ): ParsedCheckpointHeader? = runCatching {
        val scanner = Utf8JsonScanner(bytes)
        scanner.skipWhitespace()
        if (!scanner.consumeByte('{')) return null

        var schema = 1
        var logicalClock: Long? = null
        var actorId: String? = null
        var createdAt: Long? = null
        var coveredBatchIds: List<String> = emptyList()
        var leafBatchIds: List<String> = emptyList()
        var digest: String? = null
        var nodeCount = 0

        scanner.skipWhitespace()
        if (!scanner.peekByte('}')) {
            while (true) {
                scanner.skipWhitespace()
                val key = scanner.readJsonString() ?: return null
                scanner.skipWhitespace()
                if (!scanner.consumeByte(':')) return null
                scanner.skipWhitespace()
                when (key) {
                    "schema" -> {
                        val raw = scanner.readScalarSlice() ?: return null
                        schema = raw.toIntOrNull() ?: return null
                    }
                    "logicalClock" -> {
                        val raw = scanner.readScalarSlice() ?: return null
                        logicalClock = raw.toLongOrNull() ?: return null
                    }
                    "actorId" -> {
                        actorId = scanner.readJsonString() ?: return null
                    }
                    "createdAt" -> {
                        val raw = scanner.readScalarSlice() ?: return null
                        createdAt = raw.toLongOrNull() ?: return null
                    }
                    "digest" -> {
                        digest = scanner.readJsonString() ?: return null
                    }
                    "coveredBatchIds" -> {
                        val slice = scanner.readValueSlice() ?: return null
                        coveredBatchIds = AccountVaultLedger.json.decodeFromString(stringListSerializer, slice)
                    }
                    "leafBatchIds" -> {
                        val slice = scanner.readValueSlice() ?: return null
                        leafBatchIds = AccountVaultLedger.json.decodeFromString(stringListSerializer, slice)
                    }
                    "nodes" -> {
                        if (!scanner.consumeByte('[')) return null
                        scanner.skipWhitespace()
                        if (!scanner.peekByte(']')) {
                            while (true) {
                                scanner.skipWhitespace()
                                val nodeJson = scanner.readValueSlice() ?: return null
                                val node = AccountVaultLedger.json.decodeFromString(nodeSerializer, nodeJson)
                                onNode(node)
                                nodeCount++
                                scanner.skipWhitespace()
                                if (scanner.consumeByte(',')) continue
                                if (scanner.consumeByte(']')) break
                                return null
                            }
                        } else {
                            scanner.advance()
                        }
                    }
                    else -> {
                        if (!scanner.skipValue()) return null
                    }
                }
                scanner.skipWhitespace()
                if (scanner.consumeByte(',')) continue
                if (scanner.consumeByte('}')) break
                return null
            }
        } else {
            scanner.advance()
        }
        scanner.skipWhitespace()
        if (!scanner.isAtEof()) return null

        val resolvedClock = logicalClock ?: return null
        val resolvedActor = actorId ?: return null
        val resolvedCreatedAt = createdAt ?: return null
        val resolvedDigest = digest?.takeIf { it.isNotBlank() } ?: return null
        if (schema != 1) return null

        ParsedCheckpointHeader(
            schema = schema,
            logicalClock = resolvedClock,
            actorId = resolvedActor,
            createdAt = resolvedCreatedAt,
            coveredBatchIds = coveredBatchIds,
            leafBatchIds = leafBatchIds,
            digest = resolvedDigest,
            nodeCount = nodeCount,
        )
    }.getOrNull()

    /**
     * Streams a JSON-encoded [VaultCheckpointSnapshot] directly from a [Source] (e.g. a disk file)
     * without loading the full payload into a [ByteArray] or [String], delivering one decoded
     * [VaultCheckpointNode] at a time to [onNode].
     */
    fun parseSnapshotSource(
        source: Source,
        onNode: (VaultCheckpointNode) -> Unit,
    ): ParsedCheckpointHeader? = runCatching {
        val scanner = SourceUtf8JsonScanner(source)
        scanner.skipWhitespace()
        if (!scanner.consumeByte('{')) return null

        var schema = 1
        var logicalClock: Long? = null
        var actorId: String? = null
        var createdAt: Long? = null
        var coveredBatchIds: List<String> = emptyList()
        var leafBatchIds: List<String> = emptyList()
        var digest: String? = null
        var nodeCount = 0

        scanner.skipWhitespace()
        if (!scanner.peekByte('}')) {
            while (true) {
                scanner.skipWhitespace()
                val key = scanner.readJsonString() ?: return null
                scanner.skipWhitespace()
                if (!scanner.consumeByte(':')) return null
                scanner.skipWhitespace()
                when (key) {
                    "schema" -> {
                        val raw = scanner.readScalarSlice() ?: return null
                        schema = raw.toIntOrNull() ?: return null
                    }
                    "logicalClock" -> {
                        val raw = scanner.readScalarSlice() ?: return null
                        logicalClock = raw.toLongOrNull() ?: return null
                    }
                    "actorId" -> {
                        actorId = scanner.readJsonString() ?: return null
                    }
                    "createdAt" -> {
                        val raw = scanner.readScalarSlice() ?: return null
                        createdAt = raw.toLongOrNull() ?: return null
                    }
                    "digest" -> {
                        digest = scanner.readJsonString() ?: return null
                    }
                    "coveredBatchIds" -> {
                        val slice = scanner.readValueSlice() ?: return null
                        coveredBatchIds = AccountVaultLedger.json.decodeFromString(stringListSerializer, slice)
                    }
                    "leafBatchIds" -> {
                        val slice = scanner.readValueSlice() ?: return null
                        leafBatchIds = AccountVaultLedger.json.decodeFromString(stringListSerializer, slice)
                    }
                    "nodes" -> {
                        if (!scanner.consumeByte('[')) return null
                        scanner.skipWhitespace()
                        if (!scanner.peekByte(']')) {
                            while (true) {
                                scanner.skipWhitespace()
                                val nodeJson = scanner.readValueSlice() ?: return null
                                val node = AccountVaultLedger.json.decodeFromString(nodeSerializer, nodeJson)
                                onNode(node)
                                nodeCount++
                                scanner.skipWhitespace()
                                if (scanner.consumeByte(',')) continue
                                if (scanner.consumeByte(']')) break
                                return null
                            }
                        } else {
                            scanner.advance()
                        }
                    }
                    else -> {
                        if (!scanner.skipValue()) return null
                    }
                }
                scanner.skipWhitespace()
                if (scanner.consumeByte(',')) continue
                if (scanner.consumeByte('}')) break
                return null
            }
        } else {
            scanner.advance()
        }
        scanner.skipWhitespace()
        if (!scanner.isAtEof()) return null

        val resolvedClock = logicalClock ?: return null
        val resolvedActor = actorId ?: return null
        val resolvedCreatedAt = createdAt ?: return null
        val resolvedDigest = digest?.takeIf { it.isNotBlank() } ?: return null
        if (schema != 1) return null

        ParsedCheckpointHeader(
            schema = schema,
            logicalClock = resolvedClock,
            actorId = resolvedActor,
            createdAt = resolvedCreatedAt,
            coveredBatchIds = coveredBatchIds,
            leafBatchIds = leafBatchIds,
            digest = resolvedDigest,
            nodeCount = nodeCount,
        )
    }.getOrNull()

    /**
     * Streams a wire-compatible [VaultCheckpointSnapshot] JSON object directly into [sink]
     * without holding a [List] of nodes or a full JSON [String] in heap. Returns exact UTF-8 byte count written.
     */
    fun writeSnapshotToSink(
        meta: VaultCheckpointMeta,
        withNodes: ((Iterator<VaultCheckpointNode>) -> Unit) -> Unit,
        sink: Sink,
    ): Long {
        var written = 0L
        fun emitBytes(bytes: ByteArray) {
            sink.write(bytes)
            written += bytes.size.toLong()
        }
        fun emitText(text: String) {
            emitBytes(text.encodeToByteArray())
        }

        val prefix = buildString {
            append("{\"schema\":")
            append(meta.schema)
            append(",\"logicalClock\":")
            append(meta.logicalClock)
            append(",\"actorId\":")
            append(AccountVaultLedger.json.encodeToString(String.serializer(), meta.actorId))
            append(",\"createdAt\":")
            append(meta.createdAt)
            append(",\"coveredBatchIds\":")
            append(AccountVaultLedger.json.encodeToString(stringListSerializer, meta.coveredBatchIds))
            append(",\"leafBatchIds\":")
            append(AccountVaultLedger.json.encodeToString(stringListSerializer, meta.leafBatchIds))
            append(",\"nodes\":[")
        }
        emitText(prefix)

        val comma = byteArrayOf(','.code.toByte())
        withNodes { iter ->
            var first = true
            while (iter.hasNext()) {
                if (!first) emitBytes(comma) else first = false
                emitBytes(encodeNodeUtf8(iter.next()))
            }
        }

        val suffix = buildString {
            append("],\"digest\":")
            append(AccountVaultLedger.json.encodeToString(String.serializer(), meta.digest))
            append('}')
        }
        emitText(suffix)
        sink.flush()
        return written
    }

    /**
     * Computes the exact v1.8.0 snapshot [PikPakHash] digest using a two-pass streaming [RawSource],
     * holding only a single serialized [VaultCheckpointNode] in memory at any point.
     *
     * [withSortedNodes] must yield all nodes in ascending `nodeId` order (matching `sortedBy { it.nodeId }`)
     * identically on both passes and close any underlying cursor before returning.
     */
    fun computeDigestStreaming(
        logicalClock: Long,
        actorId: String,
        coveredBatchIds: List<String>,
        leafBatchIds: List<String>,
        withSortedNodes: ((Iterator<VaultCheckpointNode>) -> Unit) -> Unit,
    ): String {
        val headerBytes = buildString {
            append(logicalClock).append('|').append(actorId).append('|')
            append(coveredBatchIds.sorted().joinToString(",")).append('|')
            append(leafBatchIds.sorted().joinToString(",")).append("|[")
        }.encodeToByteArray()

        // Pass 1: exact UTF-8 byte count without buffering serialized nodes.
        var totalBytes = headerBytes.size.toLong() + 1L // +1 for closing ']'
        withSortedNodes { iter ->
            var first = true
            while (iter.hasNext()) {
                val node = iter.next()
                if (!first) totalBytes += 1L else first = false
                totalBytes += encodeNodeUtf8(node).size.toLong()
            }
        }

        // Pass 2: stream bytes directly into PikPakHash.fromSource.
        var digest = ""
        withSortedNodes { iter ->
            val rawSource = SnapshotCanonicalRawSource(headerBytes, iter)
            digest = PikPakHash.fromSource(rawSource.buffered(), totalBytes).lowercase()
        }
        return digest
    }

    /**
     * Computes a streaming [PikPakHash] over ONLY the canonical sorted nodes array (excluding
     * actorId, logicalClock, createdAt, and batch lists). Used to verify whether two snapshots
     * with identical `coveredBatchIds` actually represent identical node states before allowing
     * one to supersede/prune the other.
     */
    fun computeNodesOnlyDigestStreaming(
        withSortedNodes: ((Iterator<VaultCheckpointNode>) -> Unit) -> Unit,
    ): String {
        val headerBytes = OPEN_BRACKET_BYTES
        var totalBytes = headerBytes.size.toLong() + 1L // +1 for closing ']'
        withSortedNodes { iter ->
            var first = true
            while (iter.hasNext()) {
                val node = iter.next()
                if (!first) totalBytes += 1L else first = false
                totalBytes += encodeNodeUtf8(node).size.toLong()
            }
        }
        var digest = ""
        withSortedNodes { iter ->
            val rawSource = SnapshotCanonicalRawSource(headerBytes, iter)
            digest = PikPakHash.fromSource(rawSource.buffered(), totalBytes).lowercase()
        }
        return digest
    }

    private val OPEN_BRACKET_BYTES = byteArrayOf('['.code.toByte())

    internal fun encodeNodeUtf8(node: VaultCheckpointNode): ByteArray =
        AccountVaultLedger.json.encodeToString(nodeSerializer, node).encodeToByteArray()

    private class SnapshotCanonicalRawSource(
        headerBytes: ByteArray,
        private val nodes: Iterator<VaultCheckpointNode>,
    ) : RawSource {
        private var current: ByteArray? = headerBytes
        private var offset: Int = 0
        private var stage: Int = 0 // 0=header, 1=nodes, 2=footer, 3=eof
        private var emittedAnyNode: Boolean = false

        override fun readAtMostTo(sink: Buffer, byteCount: Long): Long {
            if (byteCount <= 0L) return 0L
            while (true) {
                val buf = current
                if (buf != null && offset < buf.size) {
                    val remaining = buf.size - offset
                    val toCopy = minOf(remaining.toLong(), byteCount).toInt()
                    sink.write(buf, offset, offset + toCopy)
                    offset += toCopy
                    return toCopy.toLong()
                }
                if (!advanceChunk()) return -1L
            }
        }

        private fun advanceChunk(): Boolean {
            when (stage) {
                0 -> {
                    stage = 1
                    return advanceChunk()
                }
                1 -> {
                    if (nodes.hasNext()) {
                        val nextNode = nodes.next()
                        if (emittedAnyNode) {
                            val nodeBytes = encodeNodeUtf8(nextNode)
                            val combined = ByteArray(1 + nodeBytes.size)
                            combined[0] = ','.code.toByte()
                            nodeBytes.copyInto(combined, destinationOffset = 1)
                            current = combined
                            offset = 0
                            return true
                        }
                        emittedAnyNode = true
                        current = encodeNodeUtf8(nextNode)
                        offset = 0
                        return true
                    }
                    stage = 2
                    current = CLOSE_BRACKET_BYTES
                    offset = 0
                    return true
                }
                2 -> {
                    stage = 3
                    current = null
                    offset = 0
                    return false
                }
                else -> return false
            }
        }

        override fun close() {
            stage = 3
            current = null
        }
    }

    private val CLOSE_BRACKET_BYTES = byteArrayOf(']'.code.toByte())

    /**
     * Minimal RFC 8259 scanner over a UTF-8 byte array.
     * Safe for arbitrary UTF-8 because ASCII structural bytes (< 0x80) never appear inside
     * multi-byte UTF-8 sequences.
     */
    private class Utf8JsonScanner(private val bytes: ByteArray) {
        private var pos = 0

        fun skipWhitespace() {
            while (pos < bytes.size) {
                when (bytes[pos].toInt()) {
                    0x20, 0x09, 0x0A, 0x0D -> pos++
                    else -> return
                }
            }
        }

        fun peekByte(ch: Char): Boolean = pos < bytes.size && bytes[pos].toInt() == ch.code

        fun isAtEof(): Boolean = pos >= bytes.size

        fun consumeByte(ch: Char): Boolean {
            if (pos < bytes.size && bytes[pos].toInt() == ch.code) {
                pos++
                return true
            }
            return false
        }

        fun advance() {
            if (pos < bytes.size) pos++
        }

        fun readJsonString(): String? {
            val start = pos
            if (!skipString()) return null
            val raw = bytes.decodeToString(startIndex = start, endIndex = pos)
            return AccountVaultLedger.json.decodeFromString(String.serializer(), raw)
        }

        fun readScalarSlice(): String? {
            val start = pos
            while (pos < bytes.size) {
                val b = bytes[pos].toInt()
                if (b == ','.code || b == '}'.code || b == ']'.code || b == 0x20 || b == 0x09 || b == 0x0A || b == 0x0D) {
                    break
                }
                pos++
            }
            if (pos == start) return null
            return bytes.decodeToString(startIndex = start, endIndex = pos)
        }

        fun readValueSlice(): String? {
            val start = pos
            if (!skipValue()) return null
            return bytes.decodeToString(startIndex = start, endIndex = pos)
        }

        fun skipValue(): Boolean {
            skipWhitespace()
            if (pos >= bytes.size) return false
            return when (bytes[pos].toInt()) {
                '"'.code -> skipString()
                '{'.code -> skipComposite('{'.code, '}'.code)
                '['.code -> skipComposite('['.code, ']'.code)
                else -> {
                    val start = pos
                    while (pos < bytes.size) {
                        val b = bytes[pos].toInt()
                        if (b == ','.code || b == '}'.code || b == ']'.code || b == 0x20 || b == 0x09 || b == 0x0A || b == 0x0D) {
                            break
                        }
                        pos++
                    }
                    pos > start
                }
            }
        }

        private fun skipString(): Boolean {
            if (pos >= bytes.size || bytes[pos].toInt() != '"'.code) return false
            pos++
            while (pos < bytes.size) {
                val b = bytes[pos++].toInt()
                if (b == '\\'.code) {
                    if (pos >= bytes.size) return false
                    pos++
                } else if (b == '"'.code) {
                    return true
                }
            }
            return false
        }

        private fun skipComposite(openCode: Int, closeCode: Int): Boolean {
            if (pos >= bytes.size || bytes[pos].toInt() != openCode) return false
            pos++
            var depth = 1
            while (pos < bytes.size && depth > 0) {
                val b = bytes[pos].toInt()
                when (b) {
                    '"'.code -> if (!skipString()) return false
                    openCode -> {
                        depth++
                        pos++
                    }
                    closeCode -> {
                        depth--
                        pos++
                    }
                    else -> pos++
                }
            }
            return depth == 0
        }
    }

    /**
     * Streaming RFC 8259 scanner over a [kotlinx.io.Source] using a single-byte lookahead and a
     * reusable small [Buffer] so arbitrary multi-hundred-megabyte snapshots can be parsed with O(1) heap.
     */
    private class SourceUtf8JsonScanner(private val source: Source) {
        private var hasLookahead = false
        private var lookahead: Int = -1
        private val tokenBuf = Buffer()

        private fun peek(): Int {
            if (!hasLookahead) {
                lookahead = if (source.exhausted()) -1 else (source.readByte().toInt() and 0xFF)
                hasLookahead = true
            }
            return lookahead
        }

        private fun nextByte(): Int {
            val b = peek()
            hasLookahead = false
            return b
        }

        fun skipWhitespace() {
            while (true) {
                when (peek()) {
                    0x20, 0x09, 0x0A, 0x0D -> nextByte()
                    else -> return
                }
            }
        }

        fun peekByte(ch: Char): Boolean = peek() == ch.code

        fun isAtEof(): Boolean = peek() == -1

        fun consumeByte(ch: Char): Boolean {
            if (peek() == ch.code) {
                nextByte()
                return true
            }
            return false
        }

        fun advance() {
            if (peek() != -1) nextByte()
        }

        fun readJsonString(): String? {
            tokenBuf.clear()
            if (!copyString(tokenBuf)) return null
            return AccountVaultLedger.json.decodeFromString(String.serializer(), tokenBuf.readString())
        }

        fun readScalarSlice(): String? {
            tokenBuf.clear()
            var count = 0
            while (true) {
                val b = peek()
                if (b == -1 || b == ','.code || b == '}'.code || b == ']'.code || b == 0x20 || b == 0x09 || b == 0x0A || b == 0x0D) {
                    break
                }
                tokenBuf.writeByte(nextByte().toByte())
                count++
            }
            if (count == 0) return null
            return tokenBuf.readString()
        }

        fun readValueSlice(): String? {
            tokenBuf.clear()
            if (!copyValue(tokenBuf)) return null
            return tokenBuf.readString()
        }

        fun skipValue(): Boolean = copyValue(null)

        private fun copyValue(out: Buffer?): Boolean {
            skipWhitespace()
            val b = peek()
            if (b == -1) return false
            return when (b) {
                '"'.code -> copyString(out)
                '{'.code -> copyComposite('{'.code, '}'.code, out)
                '['.code -> copyComposite('['.code, ']'.code, out)
                else -> {
                    var count = 0
                    while (true) {
                        val c = peek()
                        if (c == -1 || c == ','.code || c == '}'.code || c == ']'.code || c == 0x20 || c == 0x09 || c == 0x0A || c == 0x0D) {
                            break
                        }
                        val taken = nextByte()
                        out?.writeByte(taken.toByte())
                        count++
                    }
                    count > 0
                }
            }
        }

        private fun copyString(out: Buffer?): Boolean {
            if (peek() != '"'.code) return false
            out?.writeByte(nextByte().toByte()) ?: nextByte()
            while (true) {
                val b = nextByte()
                if (b == -1) return false
                out?.writeByte(b.toByte())
                if (b == '\\'.code) {
                    val esc = nextByte()
                    if (esc == -1) return false
                    out?.writeByte(esc.toByte())
                } else if (b == '"'.code) {
                    return true
                }
            }
        }

        private fun copyComposite(openCode: Int, closeCode: Int, out: Buffer?): Boolean {
            if (peek() != openCode) return false
            out?.writeByte(nextByte().toByte()) ?: nextByte()
            var depth = 1
            while (depth > 0) {
                val b = peek()
                if (b == -1) return false
                when (b) {
                    '"'.code -> if (!copyString(out)) return false
                    openCode -> {
                        depth++
                        out?.writeByte(nextByte().toByte()) ?: nextByte()
                    }
                    closeCode -> {
                        depth--
                        out?.writeByte(nextByte().toByte()) ?: nextByte()
                    }
                    else -> {
                        out?.writeByte(nextByte().toByte()) ?: nextByte()
                    }
                }
            }
            return true
        }
    }
}
