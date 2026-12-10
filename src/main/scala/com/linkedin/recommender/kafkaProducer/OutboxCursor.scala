package com.linkedin.recommender.kafkaProducer

import org.json.JSONObject

import java.io.{BufferedInputStream, ByteArrayOutputStream, FileInputStream, RandomAccessFile}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, StandardCopyOption}
import java.nio.file.attribute.BasicFileAttributes
import java.security.MessageDigest

/** Byte-based JSONL reads preserve UTF-8 and leave incomplete live writes for the next poll. */
object OutboxCursor {
  final case class Line(payload: String, nextOffset: Long)
  final case class Position(offset: Long, fileKey: String, anchor: String)

  def fileKey(path: Path): String = {
    val attributes = Files.readAttributes(path, classOf[BasicFileAttributes])
    Option(attributes.fileKey()).map(_.toString).getOrElse(attributes.creationTime().toString)
  }

  def anchor(path: Path, offset: Long): String = {
    val input = new RandomAccessFile(path.toFile, "r")
    try {
      val length = math.min(128L, offset).toInt
      input.seek(offset - length)
      val bytes = new Array[Byte](length)
      input.readFully(bytes)
      MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"${b & 0xff}%02x").mkString
    } finally input.close()
  }

  def read(path: Path, offset: Long, maxLines: Int, completeOnly: Boolean): Vector[Line] = {
    require(offset >= 0 && maxLines > 0)
    val file = new FileInputStream(path.toFile)
    file.getChannel.position(offset)
    val input = new BufferedInputStream(file)
    val result = Vector.newBuilder[Line]
    val line = new ByteArrayOutputStream()
    var position = offset
    var lines = 0
    try {
      var next = input.read()
      while (next != -1 && lines < maxLines) {
        position += 1
        if (next == 10) {
          result += Line(new String(line.toByteArray, UTF_8).stripSuffix("\r"), position)
          line.reset()
          lines += 1
        } else {
          line.write(next)
          require(line.size() <= 16 * 1024 * 1024, "A JSONL line exceeds 16 MiB")
        }
        if (lines < maxLines) next = input.read()
      }
      if (next == -1 && line.size() > 0 && !completeOnly)
        result += Line(new String(line.toByteArray, UTF_8), position)
      result.result()
    } finally input.close()
  }

  def load(cursor: Path, source: Path, context: String): Position = {
    val key = fileKey(source)
    if (!Files.exists(cursor)) return Position(0, key, anchor(source, 0))
    val saved = new JSONObject(new String(Files.readAllBytes(cursor), UTF_8))
    require(saved.getString("source") == source.toAbsolutePath.normalize().toString && saved.getString("context") == context,
      "Producer cursor belongs to another file, topic or broker. Choose a separate --checkpoint path.")
    val offset = saved.getLong("offset")
    require(offset >= 0, "Negative producer cursor offset")
    if (saved.getString("file_key") != key || Files.size(source) < offset || anchor(source, offset) != saved.getString("anchor")) {
      System.err.println("[Producer] Outbox changed or was rebuilt; restarting at byte zero. Event IDs remain unchanged.")
      Position(0, key, anchor(source, 0))
    } else Position(offset, key, saved.getString("anchor"))
  }

  def save(cursor: Path, source: Path, context: String, position: Position): Unit = {
    val absolute = cursor.toAbsolutePath
    Files.createDirectories(absolute.getParent)
    val json = new JSONObject().put("source", source.toAbsolutePath.normalize().toString)
      .put("context", context).put("offset", position.offset).put("file_key", position.fileKey)
      .put("anchor", position.anchor).put("updated_at", java.time.Instant.now().toString)
    val temp = Files.createTempFile(absolute.getParent, "producer-", ".tmp")
    try {
      Files.write(temp, json.toString(2).getBytes(UTF_8))
      val channel = java.nio.channels.FileChannel.open(temp, java.nio.file.StandardOpenOption.WRITE)
      try channel.force(true) finally channel.close()
      try Files.move(temp, absolute, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
      catch { case _: java.nio.file.AtomicMoveNotSupportedException => Files.move(temp, absolute, StandardCopyOption.REPLACE_EXISTING) }
    } finally Files.deleteIfExists(temp)
  }
}
