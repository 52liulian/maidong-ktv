package com.local.ktv

import java.io.IOException
import java.util.ArrayDeque
import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Future

/** 仅统计最近三秒的实际读取量，合并相邻读取以限制采样开销。由任务锁保护。 */
internal class TransferRate {
    private class Sample(val time: Long, var bytes: Long)
    private val samples = ArrayDeque<Sample>()
    private var first: Long? = null
    private val window = 3_000_000_000L

    private fun expire(now: Long) {
        while (samples.isNotEmpty() && now - samples.first.time >= window) samples.removeFirst()
    }

    fun record(bytes: Int, now: Long = System.nanoTime()) {
        if (bytes <= 0) return
        if (first == null) first = now
        expire(now)
        val last = samples.peekLast()
        if (last != null && now - last.time < 50_000_000L) last.bytes += bytes.toLong()
        else samples.addLast(Sample(now, bytes.toLong()))
    }

    fun bytesPerSecond(now: Long = System.nanoTime()): Long {
        val start = first ?: return 0L
        expire(now)
        val elapsed = (now - start).coerceIn(250_000_000L, window)
        return (samples.sumOf { it.bytes } * 1_000_000_000.0 / elapsed).toLong()
    }
}

/** 探测和分片共用配额。503 后本批次剩余请求串行执行。 */
internal class RangeBudget {
    companion object {
        const val TOTAL = 2
        const val PER_SONG = 2
    }
    private val monitor = java.lang.Object()
    private val songs = mutableSetOf<Any>()
    private val readers = mutableMapOf<Any, Int>()
    private var serial = false
    private var resumeAt = System.nanoTime()
    private val waiting = linkedMapOf<Any, () -> Boolean>()

    fun limit() = synchronized(monitor) { if (serial || songs.size > 1) 1 else PER_SONG }

    fun <T> song(key: Any, cancelled: () -> Boolean, priority: () -> Boolean = { false }, work: () -> T): T {
        synchronized(monitor) {
            waiting[key] = priority
            try {
                while (songs.size >= TOTAL || (serial && songs.isNotEmpty()) ||
                    (waiting.entries.firstOrNull { it.value() }?.key ?: waiting.keys.first()) != key) {
                    if (cancelled()) throw IOException("下载已暂停")
                    monitor.wait(150)
                }
                if (cancelled()) throw IOException("下载已暂停")
                songs.add(key)
            } finally {
                waiting.remove(key)
                monitor.notifyAll()
            }
        }
        try { return work() } finally {
            synchronized(monitor) {
                songs.remove(key)
                if (songs.isEmpty()) serial = false
                monitor.notifyAll()
            }
        }
    }

    fun <T> request(key: Any, cancelled: () -> Boolean, work: () -> T): T {
        var retries = 0
        while (true) {
            synchronized(monitor) {
                while (true) {
                    if (cancelled() || key !in songs) throw IOException("下载已暂停")
                    val count = readers[key] ?: 0
                    if (count < limit() && readers.values.sum() < (if (serial) 1 else TOTAL)
                        && System.nanoTime() - resumeAt >= 0) {
                        readers[key] = count + 1
                        break
                    }
                    monitor.wait(100)
                }
            }
            try {
                return work()
            } catch (error: MediaBusy) {
                synchronized(monitor) {
                    serial = true
                    resumeAt = System.nanoTime() + (1_000_000_000L shl retries)
                }
                if (++retries > 3) throw error
            } finally {
                synchronized(monitor) {
                    val left = readers.getValue(key) - 1
                    if (left == 0) readers.remove(key) else readers[key] = left
                    monitor.notifyAll()
                }
            }
        }
    }
}

internal class MediaBusy : IOException("媒体服务器 HTTP 503，服务暂时不可用")

/** 并发预取，按偏移顺序提交已校验的分片。 */
internal object OrderedRangePrefetch {
    fun <T> transfer(start: Long, total: Long, chunk: Int, executor: ExecutorService,
                     cancelled: () -> Boolean, fetch: (Long, Long) -> T,
                     commit: (Long, Long, T) -> Unit, limit: () -> Int = { RangeBudget.PER_SONG }) {
        require(start in 0..total && chunk > 0)
        data class Pending<T>(val start: Long, val stop: Long, val future: Future<T>)
        val pending = ArrayDeque<Pending<T>>()
        var scheduled = start
        fun fill() {
            val capacity = limit().coerceIn(1, RangeBudget.PER_SONG)
            while (pending.size < capacity && scheduled < total) {
                if (cancelled()) throw IOException("下载已暂停")
                val from = scheduled
                val until = minOf(total, from + chunk)
                pending.addLast(Pending(from, until, executor.submit<T> { fetch(from, until) }))
                scheduled = until
            }
        }
        try {
            fill()
            while (pending.isNotEmpty()) {
                if (cancelled()) throw IOException("下载已暂停")
                val next = pending.first
                val data = try { next.future.get() }
                catch (error: ExecutionException) {
                    throw (error.cause as? Exception ?: IOException("分段下载失败", error.cause))
                }
                if (cancelled()) throw IOException("下载已暂停")
                commit(next.start, next.stop, data)
                pending.removeFirst()
                fill()
            }
        } finally {
            pending.forEach { it.future.cancel(true) }
        }
    }
}
