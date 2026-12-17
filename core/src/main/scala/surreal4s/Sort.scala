package surreal4s

import surreal4s.codec.FieldNaming

enum SortDirection:
  case Asc
  case Desc

  def sql: String =
    this match
      case Asc  => "ASC"
      case Desc => "DESC"

final case class Sort[A](field: FieldRef, direction: SortDirection):
  private[surreal4s] def render(naming: FieldNaming): String =
    s"${field.render(naming)} ${direction.sql}"
