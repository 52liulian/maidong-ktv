package com.local.ktv

import org.junit.Assert.*
import org.junit.Test
import java.io.IOException
import java.util.Collections
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class OrderedRangePrefetchTest {
    @Test fun sharesSlotsAndFallsBackAfterBusy() {
        val budget = RangeBudget()
        budget.song("a", { false }) {
            assertEquals(2, budget.limit())
            budget.song("b", { false }) { assertEquals(1, budget.limit()) }
            var attempts = 0
            val result = budget.request("a", { false }) {
                if (attempts++ == 0) throw MediaBusy()
                budget.limit()
            }
            assertEquals(1, result)
            assertEquals(2, attempts)
        }
        assertEquals(2, budget.limit())
    }

    @Test fun rateDropsOldSamplesAndReturnsToZero() {
        val rate = TransferRate()
        assertEquals(0L, rate.bytesPerSecond(0))
        rate.record(3000, 0)
        assertEquals(3000L, rate.bytesPerSecond(1_000_000_000L))
        rate.record(6000, 2_000_000_000L)
        assertEquals(2000L, rate.bytesPerSecond(3_000_000_000L))
        assertEquals(0L, rate.bytesPerSecond(5_000_000_000L))
    }

    @Test fun singleSongCanUseTwoReadersAndRefillAfterQuotaChange() {
        val workers = Executors.newFixedThreadPool(2)
        val ready = CountDownLatch(2)
        val commits = mutableListOf<Long>()
        var limit = 2
        try {
            OrderedRangePrefetch.transfer(0, 20, 1, workers, { false }, { start, _ ->
                ready.countDown()
                check(ready.await(5, TimeUnit.SECONDS))
                start
            }, { start, _, data ->
                assertEquals(start, data)
                commits += start
                limit = if (start < 10) 1 else 2
            }, { limit })
            assertEquals((0L until 20L).toList(), commits)
        } finally { workers.shutdownNow() }
    }
    @Test fun outOfOrderRepliesStillCommitContiguouslyAndKeepTwoReaders() {
        val workers = Executors.newFixedThreadPool(4)
        val secondFinished = CountDownLatch(1)
        val firstStarted = CountDownLatch(1)
        val active = AtomicInteger()
        val maximum = AtomicInteger()
        val committed = mutableListOf<Long>()
        try {
            OrderedRangePrefetch.transfer(0, 25, 10, workers, { false }, { start, stop ->
                val count = active.incrementAndGet()
                maximum.updateAndGet { maxOf(it, count) }
                try {
                    if (start == 0L) { firstStarted.countDown(); assertTrue(secondFinished.await(2, TimeUnit.SECONDS)) }
                    if (start == 10L) { assertTrue(firstStarted.await(2, TimeUnit.SECONDS)); secondFinished.countDown() }
                    ByteArray((stop - start).toInt()) { start.toByte() }
                } finally { active.decrementAndGet() }
            }, { start, stop, data ->
                committed += start
                assertEquals(stop - start, data.size.toLong())
                assertTrue(data.all { it == start.toByte() })
            }, limit = { 2 })
            assertEquals(listOf(0L, 10L, 20L), committed)
            assertEquals(2, maximum.get())
        } finally { workers.shutdownNow() }
    }

    @Test fun failedRangeNeverCommitsLaterData() {
        val workers = Executors.newFixedThreadPool(2)
        val committed = mutableListOf<Long>()
        try {
            val failure = assertThrows(IOException::class.java) {
                OrderedRangePrefetch.transfer(0, 40, 10, workers, { false },
                    { start, _ -> if (start == 10L) throw IOException("network"); start },
                    { start, _, _ -> committed += start })
            }
            assertEquals("network", failure.message)
            assertEquals(listOf(0L), committed)
        } finally { workers.shutdownNow() }
    }

    @Test fun cancelAfterFirstCommitStopsAllFurtherCommits() {
        val workers = Executors.newFixedThreadPool(2)
        val cancelled = AtomicBoolean()
        val committed = mutableListOf<Long>()
        try {
            assertThrows(IOException::class.java) {
                OrderedRangePrefetch.transfer(0, 100, 10, workers, cancelled::get,
                    { start, _ -> start }, { start, _, _ -> committed += start; cancelled.set(true) })
            }
            assertEquals(listOf(0L), committed)
        } finally { workers.shutdownNow() }
    }

    @Test fun resumesFromExistingPrefixAndIncludesOneByteTail() {
        val workers = Executors.newFixedThreadPool(2)
        val spans = mutableListOf<Pair<Long, Long>>()
        try {
            OrderedRangePrefetch.transfer(63, 84, 10, workers, { false },
                { start, stop -> start to stop }, { start, stop, data ->
                    assertEquals(start to stop, data)
                    spans += data
                })
            assertEquals(listOf(63L to 73L, 73L to 83L, 83L to 84L), spans)
        } finally { workers.shutdownNow() }
    }

    @Test fun failedDiskWriteDoesNotCommitFollowingPrefetch() {
        val workers = Executors.newFixedThreadPool(2)
        val writes = AtomicInteger()
        try {
            assertThrows(IOException::class.java) {
                OrderedRangePrefetch.transfer(0, 30, 10, workers, { false },
                    { start, _ -> start }, { _, _, _ -> writes.incrementAndGet(); throw IOException("disk") })
            }
            assertEquals(1, writes.get())
        } finally { workers.shutdownNow() }
    }
    @Test fun twoSongsKeepOneReaderEachAndRetryWithoutMissingBytes() {
        val gate = RangeBudget()
        val jobs = Executors.newFixedThreadPool(2)
        val readers = Executors.newFixedThreadPool(2)
        val started = CountDownLatch(2)
        val firstReads = CountDownLatch(2)
        val busy = AtomicBoolean(true)
        val active = AtomicInteger()
        val peak = AtomicInteger()
        try {
            val results = listOf(54078585L, 31190178L).map { size ->
                jobs.submit<Boolean> {
                    gate.song(size, { false }) {
                        started.countDown()
                        check(started.await(5, TimeUnit.SECONDS))
                        val digest = java.security.MessageDigest.getInstance("SHA-256")
                        val expected = java.security.MessageDigest.getInstance("SHA-256")
                        var written = 0L
                        OrderedRangePrefetch.transfer(0, size, 2097152, readers, { false },
                            { start, stop ->
                                gate.request(size, { false }) {
                                    val count = active.incrementAndGet()
                                    try {
                                        peak.updateAndGet { maxOf(it, count) }
                                        if (start == 0L) {
                                            firstReads.countDown()
                                            check(firstReads.await(5, TimeUnit.SECONDS))
                                            if (busy.compareAndSet(true, false)) throw MediaBusy()
                                        } else check(count == 1)
                                        ByteArray((stop - start).toInt()) { ((start / 2097152) + it).toByte() }
                                    } finally { active.decrementAndGet() }
                                }
                            },
                            { start, stop, data ->
                                check(start == written)
                                digest.update(data)
                                expected.update(ByteArray((stop - start).toInt()) { ((written / 2097152) + it).toByte() })
                                written = stop
                            }, gate::limit)
                        written == size && digest.digest().contentEquals(expected.digest())
                    }
                }
            }
            results.forEach { assertTrue(it.get(20, TimeUnit.SECONDS)) }
            assertEquals(2, peak.get())
            assertFalse(busy.get())
        } finally {
            readers.shutdownNow()
            jobs.shutdownNow()
        }
    }
    @Test fun thirdSongWaitsAndCancelledQueueEntryDoesNotStart() {
        val gate = RangeBudget()
        val pool = Executors.newSingleThreadExecutor()
        val waiting = CountDownLatch(1)
        try {
            gate.song("first", { false }) {
                val third = gate.song("second", { false }) {
                    val pending = pool.submit<Int> {
                        gate.song("third", { waiting.countDown(); false }) { gate.limit() }
                    }
                    assertTrue(waiting.await(2, TimeUnit.SECONDS))
                    assertFalse(pending.isDone)
                    pending
                }
                assertEquals(1, third.get(2, TimeUnit.SECONDS))
                assertThrows(IOException::class.java) {
                    gate.song("cancelled", { true }) { fail("取消后不应启动") }
                }
                assertEquals(2, gate.limit())
            }
        } finally { pool.shutdownNow() }
    }
}
