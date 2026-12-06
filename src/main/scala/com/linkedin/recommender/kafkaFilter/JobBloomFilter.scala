package com.linkedin.recommender.kafkaFilter

import java.util.concurrent.atomic.{AtomicIntegerArray, AtomicLong}
import scala.util.hashing.MurmurHash3

/** Probabilistic membership cache. A positive result always needs exact verification. */
final class JobBloomFilter(
    expectedInsertions: Int = 100000,
    falsePositiveRate: Double = 0.01
) extends Serializable {
  require(expectedInsertions > 0, "expectedInsertions must be positive")
  require(java.lang.Double.isFinite(falsePositiveRate) &&
    falsePositiveRate > 0.0 && falsePositiveRate < 1.0,
    "falsePositiveRate must be finite and between 0 and 1")

  private val requestedBits = math.ceil(
    -expectedInsertions.toDouble * math.log(falsePositiveRate) / math.pow(math.log(2), 2)
  ).max(64.0)
  require(requestedBits <= Int.MaxValue.toDouble, "Bloom filter exceeds supported capacity")

  private val numBits = requestedBits.toInt
  private val numHashFunctions = math.max(
    1, ((numBits.toDouble / expectedInsertions) * math.log(2)).round.toInt
  )
  private val bits = new AtomicIntegerArray(((numBits.toLong + 31L) / 32L).toInt)
  private val additions = new AtomicLong(0)

  def add(item: String): Unit = {
    if (item != null && item.nonEmpty) {
      indexes(item).foreach(setBit)
      additions.incrementAndGet()
    }
  }

  def mightContain(item: String): Boolean =
    item != null && item.nonEmpty && indexes(item).forall { index =>
      (bits.get(index / 32) & (1 << (index % 32))) != 0
    }

  /** Number of add calls, including repeated keys; this is not a unique-key count. */
  def size(): Long = additions.get()
  def bitSize(): Int = numBits
  def hashFunctionsCount(): Int = numHashFunctions

  private def setBit(index: Int): Unit = {
    val word = index / 32
    val mask = 1 << (index % 32)
    var done = false
    while (!done) {
      val previous = bits.get(word)
      done = (previous & mask) != 0 || bits.compareAndSet(word, previous, previous | mask)
    }
  }

  private def indexes(item: String): Array[Int] = {
    val first = MurmurHash3.stringHash(item, 0).toLong
    val second = MurmurHash3.stringHash(item, 0x5bd1e995).toLong | 1L
    Array.tabulate(numHashFunctions) { i =>
      java.lang.Math.floorMod(first + i.toLong * second, numBits.toLong).toInt
    }
  }
}
