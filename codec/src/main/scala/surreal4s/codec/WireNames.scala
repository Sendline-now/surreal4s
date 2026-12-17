package surreal4s.codec

import scala.collection.mutable

private[codec] final class WireNames(labels: Array[String]):
  import WireNames.Names

  private val plain: Names = Names(FieldNaming.identity, labels)
  private var last: Names  = plain

  def of(naming: FieldNaming): Names =
    if naming eq FieldNaming.identity then plain
    else
      val recent = last
      if recent.naming eq naming then recent
      else
        val fresh = Names(naming, labels.map(naming.encode))
        last = fresh
        fresh

private[codec] object WireNames:
  final class Names(val naming: FieldNaming, val wire: Array[String]):
    val index: Map[String, Int] = wire.zipWithIndex.toMap
    val distinct: Boolean       = index.size == wire.length

    val keys: Array[Array[Byte]] = wire.map { name =>
      val writer = new CborWriter(name.length + 9)
      writer.writeText(name)
      writer.toByteArray
    }

private[codec] final class SeenKeys:
  private var first: String               = null
  private var rest: mutable.Set[String]   = null

  def add(key: String): Boolean =
    if first == null then
      first = key
      true
    else if first == key then false
    else
      if rest == null
      then rest = mutable.HashSet.empty
      rest.add(key)
