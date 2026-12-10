package com.linkedin.recommender.common

import org.json.JSONArray

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import scala.collection.JavaConverters._

/** Stable document IDs: the same parts always give the same SHA-256 key. */
object Keys {
  def of(parts: String*): String = {
    val bytes = new JSONArray(parts.asJava).toString.getBytes(UTF_8)
    MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"${b & 0xff}%02x").mkString
  }
}
