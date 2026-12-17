package surreal4s.codec

enum PathSegment:
  case Field(name: String)
  case Index(index: Int)

opaque type FieldPath = Vector[PathSegment]

object FieldPath:
  val Root: FieldPath = Vector.empty

  def apply(segments: PathSegment*): FieldPath = segments.toVector

  def of(fields: String*): FieldPath = fields.toVector.map(PathSegment.Field(_))

  extension (self: FieldPath)
    def field(name: String): FieldPath                 = self :+ PathSegment.Field(name)
    def index(idx: Int): FieldPath                     = self :+ PathSegment.Index(idx)
    def segments: Vector[PathSegment]                  = self
    def isEmpty: Boolean                               = self.isEmpty
    private[codec] def ++(inner: FieldPath): FieldPath = self.concat(inner)
    def render: String                                 =
      val sb = new StringBuilder("$")
      self.foreach {
        case PathSegment.Field(name) =>
          sb.append('.')
          sb.append(name)
        case PathSegment.Index(idx)  =>
          sb.append('[')
          sb.append(idx)
          sb.append(']')
      }
      sb.toString

enum DecodingError:
  case NumericOverflow(path: FieldPath, observed: String, targetType: String)
  case UnknownTag(path: FieldPath, tag: Long)
  case TypeMismatch(path: FieldPath, expected: String, actual: String)
  case MissingField(path: FieldPath, field: String, expectedType: String)
  case InvalidRecordId(path: FieldPath, detail: String)
  case TableMismatch(path: FieldPath, expected: String, actual: String)
  case DuplicateKey(path: FieldPath, key: String)
  case MalformedCbor(path: FieldPath, detail: String)
  case ValidationFailed(path: FieldPath, detail: String)

  def path: FieldPath

  private[codec] def within(parent: FieldPath): DecodingError =
    val full: FieldPath = parent ++ path
    this match
      case e: NumericOverflow  => e.copy(path = full)
      case e: UnknownTag       => e.copy(path = full)
      case e: TypeMismatch     => e.copy(path = full)
      case e: MissingField     => e.copy(path = full)
      case e: InvalidRecordId  => e.copy(path = full)
      case e: TableMismatch    => e.copy(path = full)
      case e: DuplicateKey     => e.copy(path = full)
      case e: MalformedCbor    => e.copy(path = full)
      case e: ValidationFailed => e.copy(path = full)
  end within

  def message: String =
    this match
      case NumericOverflow(p, observed, target) =>
        s"Numeric overflow at ${p.render}: value $observed does not fit $target"
      case UnknownTag(p, tag)                   =>
        s"Unknown or unsupported CBOR tag $tag at ${p.render}"
      case TypeMismatch(p, expected, actual)    =>
        s"Type mismatch at ${p.render}: expected $expected, got $actual"
      case MissingField(p, field, expectedType) =>
        s"Missing required field '$field' ($expectedType) at ${p.render}"
      case InvalidRecordId(p, detail)           =>
        s"Invalid RecordId at ${p.render}: $detail"
      case TableMismatch(p, expected, actual)   =>
        s"RecordId table mismatch at ${p.render}: expected '$expected', got '$actual'"
      case DuplicateKey(p, key)                 =>
        s"Duplicate CBOR map key '$key' at ${p.render}"
      case MalformedCbor(p, detail)             =>
        s"Malformed CBOR at ${p.render}: $detail"
      case ValidationFailed(p, detail)          =>
        s"Validation failed at ${p.render}: $detail"
