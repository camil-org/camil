//> using scala "3.7.3"
//
// Updates `target`, `target_lines` and `src_lines` of each entry in examples-mapping.yml.
//
// Usage, from the repository root: scala-cli run .scripts/update-mapping-lines.scala
//
// Both ranges go from line 1 to the line right before the definition of `handleProgramForPeer`, respectively
// in the target file and in the file with the same name in examples/src. Files not defining it, i.e. those
// relying on CollectiveExampleSupport, are cut right before `main` instead.
// Line ranges need a regular file, hence targets that are folders are replaced by the only Scala file inside.
// Everything else in the mapping is left untouched, and running the script again changes nothing.

import java.nio.file.{ Files, Path, Paths }
import scala.jdk.CollectionConverters.*

val MappingPath = Paths.get("examples-mapping.yml")
val SrcRoot = Paths.get("examples/src/io/github/party")

val Target = """^(\s*)target:\s*(\S+)\s*$""".r
val GeneratedKey = """^\s*(target_lines|src_lines):.*$""".r
val Boundaries = List("""\bdef handleProgramForPeer\b""".r, """\bdef main\b""".r)

@main def updateMappingLines(): Unit =
  val updated = Files.readAllLines(MappingPath).asScala.toList.flatMap {
    case GeneratedKey(_) => Nil
    case Target(indent, target) =>
      val file = scalaFile(Paths.get(target))
      List(
        s"${indent}target: $file",
        s"${indent}target_lines: ${protocolLines(file)}",
        s"${indent}src_lines: ${protocolLines(SrcRoot.resolve(file.getFileName))}",
      )
    case line => List(line)
  }
  // Written only once every entry has been resolved, so that a failure never leaves a partial mapping.
  Files.writeString(MappingPath, updated.mkString("", "\n", "\n"))
  println(s"Updated $MappingPath")

def scalaFile(target: Path): Path =
  if Files.isRegularFile(target) then target
  else
    val stream = Files.list(target)
    val files = try stream.iterator().asScala.filter(_.toString.endsWith(".scala")).toList
    finally stream.close()
    files match
      case file :: Nil => file
      case _ => sys.error(s"$target: expected exactly one Scala file, found ${files.size}. Set the file as target.")

def protocolLines(file: Path): String =
  val lines = Files.readAllLines(file).asScala.toList
  // The index of the boundary is 0-based, hence it is also the 1-based number of the line before it.
  Boundaries.map(b => lines.indexWhere(b.findFirstIn(_).nonEmpty)).find(_ > 0) match
    case Some(end) => s"1-$end"
    case None => sys.error(s"$file: neither handleProgramForPeer nor main found")
