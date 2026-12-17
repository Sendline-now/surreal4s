package surreal4s.benchmarks

import io.bullet.borer.Codec
import io.bullet.borer.derivation.MapBasedCodecs

import surreal4s.codec.SurrealCodec

final case class Delivery(street: String, city: String, zip: String, country: String) derives SurrealCodec

final case class Item(sku: String, title: String, quantity: Int, price: Double) derives SurrealCodec

final case class Order(
    customer: String,
    email: String,
    status: String,
    currency: String,
    total: Double,
    paid: Boolean,
    revision: Int,
    note: String,
    tags: List[String],
    delivery: Delivery,
    items: List[Item],
) derives SurrealCodec

object Order:

  def numbered(n: Int): Order =
    Order(
      customer = s"customer-${n % 100}",
      email = s"customer-${n % 100}@example.com",
      status = "paid",
      currency = "EUR",
      total = 249.5 + n,
      paid = true,
      revision = n % 10,
      note = "Leave the parcel at the reception",
      tags = List("web", "gift"),
      delivery = Delivery("12 High Street", "Amsterdam", "1011 AB", "NL"),
      items = List.tabulate(10)(i => Item(s"sku-$i", s"Product number $i", i + 1, 9.95 + i)),
    )

  object Derived:
    given Codec[Delivery] = MapBasedCodecs.deriveCodec
    given Codec[Item]     = MapBasedCodecs.deriveCodec
    given Codec[Order]    = MapBasedCodecs.deriveCodec
