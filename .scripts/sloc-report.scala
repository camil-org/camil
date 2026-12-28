//> using scala "3.7.3"
//
// Helper at `scala-cli run .scripts/sloc-report.scala -- --help`

import java.nio.file.{ Files, Path, Paths }
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters.*
import scala.sys.process.*

final case class Mapping(
    source: String,
    target: String,
    paradigm: String,
    sourceLines: Option[String] = None,
    targetLines: Option[String] = None,
    srcLines: Option[String] = None,
)

final case class Result(
    mapping: Mapping,
    sourceLoc: Either[String, Int],
    targetLoc: Either[String, Int],
    srcLoc: Option[Either[String, Int]] = None,
)

final case class LineSpan(start: Int, end: Int)

/** Adds a column with the SLOC of the same case studies as they are in the Scala source set. */
val WithSrcFlag = "--with-src"
val SrcRoot = "examples/src/io/github/party"

val HelpFlags = Set("-h", "--help")
val Help =
  """Reports the SLOC of the case studies listed in examples-mapping.yml, comparing the original
    |implementations (source) with the CaMiL ones (target).
    |Totals are given overall and by paradigm.
    |Blank lines and comments, license headers included, are not counted.
    |
    |Usage: scala-cli run .scripts/sloc-report.scala -- [options] [output-path]
    |
    |Requires cloc on the PATH. Run it from the repository root.
    |
    |Arguments:
    |  output-path   where to save the report (default: sloc-report.txt)
    |
    |Options:
    |  --with-src    add a column counting the same case studies in examples/src
    |  -h, --help    show this help
    |
    |Examples:
    |  scala-cli run .scripts/sloc-report.scala
    |  scala-cli run .scripts/sloc-report.scala -- out/report.txt
    |  scala-cli run .scripts/sloc-report.scala -- --with-src
    |  scala-cli run .scripts/sloc-report.scala -- --with-src out/report.txt
    |
    |Note: file types unknown to cloc are either counted by raw lines, blanks and comments included
    |(e.g. .jif, .at), or left out when the folder has other recognised files (e.g. .chh, .choral).""".stripMargin

@main def run(args: String*): Unit =
  if args.exists(HelpFlags.contains) then println(Help) else generateReport(args)

def generateReport(args: Seq[String]): Unit =
  val (flags, outputArg) = args.partition(_ == WithSrcFlag)
  val withSrc = flags.nonEmpty
  val repoRoot = Paths.get("")
  val mappingPath = repoRoot.resolve("examples-mapping.yml")

  requireCloc()

  val mappings = readMappings(mappingPath)
  if mappings.isEmpty then
    System.err.println("No mappings found in examples-mapping.yml")
    sys.exit(1)

  val results = mappings.map { m =>
    Result(
      m,
      countWithOptionalLines(repoRoot.resolve(m.source), m.sourceLines),
      countWithOptionalLines(repoRoot.resolve(m.target), m.targetLines),
      Option.when(withSrc)(countInSourceSet(repoRoot, m)),
    )
  }

  val report = formatByCaseStudy(results) + "\n\n" + formatByParadigm(results)
  println(report)

  val outputPath = outputArg.headOption.map(Paths.get(_)).getOrElse(repoRoot.resolve("sloc-report.txt"))
  Option(outputPath.getParent).foreach { parent => if !Files.exists(parent) then Files.createDirectories(parent) }
  Files.writeString(outputPath, report)
  println(s"\nSaved report to ${outputPath.toAbsolutePath.normalize}")
end generateReport

def requireCloc(): Unit =
  val exit = try Process(Seq("cloc", "--version")).!(ProcessLogger(_ => ()))
  catch case _: Throwable => -1
  if exit != 0 then
    System.err.println("cloc is required but not found. Install cloc and retry.")
    sys.exit(1)

def readMappings(path: Path): List[Mapping] =
  val srcItemPattern = """^\s*-\s*source:\s*(.+)\s*$""".r
  val keyPattern = """^\s*([a-zA-Z_][a-zA-Z0-9_-]*)\s*:\s*(.+)\s*$""".r

  val buffer = ListBuffer.empty[Mapping]
  var source: Option[String] = None
  var target: Option[String] = None
  var paradigm: Option[String] = None
  var sourceLines: Option[String] = None
  var targetLines: Option[String] = None
  var srcLines: Option[String] = None

  def flushCurrent(): Unit =
    for
      src <- source
      tgt <- target
    do buffer += Mapping(src, tgt, paradigm.getOrElse("Unknown"), sourceLines, targetLines, srcLines)

    source = None
    target = None
    paradigm = None
    sourceLines = None
    targetLines = None
    srcLines = None

  for line <- Files.readAllLines(path).asScala do
    line match
      case srcItemPattern(value) =>
        flushCurrent()
        source = cleanMappingValue(value)
      case keyPattern(key, value) if source.nonEmpty =>
        key match
          case "source" => source = cleanMappingValue(value)
          case "target" => target = cleanMappingValue(value)
          case "paradigm" => paradigm = cleanMappingValue(value)
          case "source_lines" => sourceLines = cleanMappingValue(value)
          case "target_lines" => targetLines = cleanMappingValue(value)
          case "src_lines" => srcLines = cleanMappingValue(value)
          case _ =>
      case _ =>

  flushCurrent()
  buffer.filterNot(_.source.contains("???")).toList
end readMappings

def cleanMappingValue(value: String): Option[String] =
  val trimmed = value.trim
  if trimmed.isEmpty then None
  else
    val unquoted =
      if trimmed.length >= 2 && ((trimmed.head == '"' && trimmed.last == '"') || (trimmed.head == '\'' && trimmed.last == '\'')) then
        trimmed.substring(1, trimmed.length - 1)
      else trimmed
    Some(unquoted.trim).filter(_.nonEmpty)

def countWithOptionalLines(path: Path, lineSpec: Option[String]): Either[String, Int] =
  lineSpec match
    case Some(spec) => clocCountForLineSpec(path, spec)
    case None => clocCount(path)

/** Counts the lines of the file in the Scala source set having the same name of the mapping's target. */
def countInSourceSet(repoRoot: Path, mapping: Mapping): Either[String, Int] =
  val file = repoRoot.resolve(SrcRoot).resolve(Paths.get(mapping.target).getFileName)
  mapping.srcLines.toRight("missing src_lines").flatMap(clocCountForLineSpec(file, _))

def clocCountForLineSpec(path: Path, lineSpec: String): Either[String, Int] =
  if !Files.exists(path) then Left("missing")
  else if !Files.isRegularFile(path) then Left("line range requires regular file")
  else
    parseLineSpec(lineSpec).flatMap { spans =>
      val lines = Files.readAllLines(path).asScala.toIndexedSeq
      val maxLine = lines.length

      spans.find(_.end > maxLine) match
        case Some(_) => Left(s"line range out of bounds (max line $maxLine)")
        case None =>
          val selected = spans.flatMap(span => lines.slice(span.start - 1, span.end))
          val fileName = Option(path.getFileName).map(_.toString).getOrElse("slice.txt")
          val tempFile = Files.createTempFile("sloc-lines-", s"-$fileName")
          try
            Files.write(tempFile, selected.asJava)
            clocCount(tempFile)
          catch case e: Throwable => Left(s"line-range count error: ${e.getMessage}")
          finally Files.deleteIfExists(tempFile)
    }

def parseLineSpec(spec: String): Either[String, List[LineSpan]] =
  val tokens = spec.split(',').iterator.map(_.trim).filter(_.nonEmpty).toList
  if tokens.isEmpty then Left("invalid line range syntax: empty")
  else
    val parsed = tokens.map(parseLineToken)
    parsed.collectFirst { case Left(err) => err } match
      case Some(err) => Left(err)
      case None => Right(parsed.collect { case Right(span) => span })

def parseLineToken(token: String): Either[String, LineSpan] =
  val singleLinePattern = raw"(\d+)".r
  val rangePattern = raw"(\d+)-(\d+)".r

  token match
    case singleLinePattern(n) =>
      toPositiveLineNumber(n).map(line => LineSpan(line, line))
    case rangePattern(start, end) =>
      for
        startLine <- toPositiveLineNumber(start)
        endLine <- toPositiveLineNumber(end)
        span <-
          if startLine <= endLine then Right(LineSpan(startLine, endLine))
          else Left(s"invalid line range '$token': start > end")
      yield span
    case _ => Left(s"invalid line range syntax: '$token'")

def toPositiveLineNumber(value: String): Either[String, Int] =
  value.toIntOption match
    case Some(line) if line > 0 => Right(line)
    case _ => Left(s"invalid line range syntax: '$value'")

def clocCount(path: Path): Either[String, Int] =
  if !Files.exists(path) then Left("missing")
  else
    val stdout = new StringBuilder
    val stderr = new StringBuilder
    val exit = Process(Seq("cloc", "--csv", "--quiet", path.toString))
      .!(ProcessLogger(line => stdout.append(line).append('\n'), err => stderr.append(err).append('\n')))

    val hasErrorInOutput = (stdout.toString + "\n" + stderr.toString).toLowerCase.contains("error")
    if exit != 0 || hasErrorInOutput then countFileLines(path)
    else
      val lines = stdout.toString.linesIterator.filterNot(_.trim.isEmpty).toList
      val dataLineOpt = lines.reverse.find(line => !line.startsWith("files"))
      dataLineOpt
        .flatMap(line => line.split(',').map(_.trim).lastOption.flatMap(_.toIntOption))
        .toRight("unexpected cloc output")
        .orElse(countFileLines(path))

def countFileLines(path: Path): Either[String, Int] =
  def countLinesInFile(file: Path): Int =
    val reader = Files.newBufferedReader(file)
    try Iterator.continually(reader.readLine()).takeWhile(_ != null).size
    finally reader.close()

  try
    if Files.isRegularFile(path) then Right(countLinesInFile(path))
    else if Files.isDirectory(path) then
      val stream = Files.walk(path)
      try
        val total = stream
          .iterator()
          .asScala
          .filter(Files.isRegularFile(_))
          .map(countLinesInFile)
          .sum
        Right(total)
      finally stream.close()
    else Left("not a regular file or directory")
  catch case e: Throwable => Left(s"line-count error: ${e.getMessage}")
end countFileLines

def formatByCaseStudy(results: List[Result]): String =
  val rows = results.map { r =>
    Seq(r.mapping.source, r.mapping.target) ++ (Seq(r.sourceLoc, r.targetLoc) ++ r.srcLoc).map(_.fold(identity, _.toString))
  }
  formatTable(Seq("Source", "Target") ++ slocHeader(results), rows, Seq("Total", "") ++ slocTotals(results))

/** Case studies mixing more paradigms are grouped on their own, so that each one is counted exactly once. */
def formatByParadigm(results: List[Result]): String =
  val rows = results.groupBy(_.mapping.paradigm).toList.sortBy(_._1).map { (paradigm, group) =>
    Seq(paradigm, group.size.toString) ++ slocTotals(group)
  }
  formatTable(Seq("Paradigm", "Case studies") ++ slocHeader(results), rows, Seq("Total", results.size.toString) ++ slocTotals(results))

def slocHeader(results: List[Result]): Seq[String] =
  Seq("Source SLOC", "Target SLOC") ++ Option.when(results.exists(_.srcLoc.nonEmpty))("Src SLOC")

def slocTotals(results: List[Result]): Seq[String] =
  def total(counts: List[Either[String, Int]]) = counts.flatMap(_.toOption).sum.toString
  Seq(total(results.map(_.sourceLoc)), total(results.map(_.targetLoc)))
    ++ Option.when(results.exists(_.srcLoc.nonEmpty))(total(results.flatMap(_.srcLoc)))

def formatTable(header: Seq[String], rows: List[Seq[String]], totals: Seq[String]): String =
  val allRows = header +: rows :+ totals
  val widths = header.indices.map(i => allRows.map(_(i).length).max)

  def formatRow(row: Seq[String]) = row.zip(widths).map { case (cell, width) => cell.padTo(width, ' ') }.mkString(" | ")
  val divider = widths.map(w => "-" * w).mkString("-+-")

  (Seq(formatRow(header), divider) ++ rows.map(formatRow) ++ Seq(divider, formatRow(totals))).mkString("\n").stripTrailing
