package surreal4s.benchmarks

import io.bullet.borer.{Codec, Decoder, Encoder, Reader, Writer}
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

  object HandWritten:
    given Encoder[Order] = Encoder { (writer, order) =>
      writer
        .writeMapOpen(11)
        .writeString("customer")
        .writeString(order.customer)
        .writeString("email")
        .writeString(order.email)
        .writeString("status")
        .writeString(order.status)
        .writeString("currency")
        .writeString(order.currency)
        .writeString("total")
        .writeDouble(order.total)
        .writeString("paid")
        .writeBoolean(order.paid)
        .writeString("revision")
        .writeInt(order.revision)
        .writeString("note")
        .writeString(order.note)
        .writeString("tags")
        .writeArrayOpen(order.tags.size): Unit
      order.tags.foreach(writer.writeString(_): Unit)
      writer.writeArrayClose().writeString("delivery"): Unit
      writeDelivery(writer, order.delivery)
      writer.writeString("items").writeArrayOpen(order.items.size): Unit
      order.items.foreach(writeItem(writer, _))
      writer.writeArrayClose().writeMapClose()
    }

    given Decoder[Order] = Decoder { reader =>
      var customer = ""
      var email    = ""
      var status   = ""
      var currency = ""
      var total    = 0.0
      var paid     = false
      var revision = 0
      var note     = ""
      var tags     = List.empty[String]
      var delivery = Delivery("", "", "", "")
      var items    = List.empty[Item]
      eachField(reader) {
        case "customer" => customer = reader.readString()
        case "email"    => email = reader.readString()
        case "status"   => status = reader.readString()
        case "currency" => currency = reader.readString()
        case "total"    => total = reader.readDouble()
        case "paid"     => paid = reader.readBoolean()
        case "revision" => revision = reader.readInt()
        case "note"     => note = reader.readString()
        case "tags"     => tags = list(reader)(reader.readString())
        case "delivery" => delivery = readDelivery(reader)
        case "items"    => items = list(reader)(readItem(reader))
        case _          => reader.skipElement()
      }
      Order(customer, email, status, currency, total, paid, revision, note, tags, delivery, items)
    }

    private def writeDelivery(writer: Writer, delivery: Delivery): Unit =
      writer
        .writeMapOpen(4)
        .writeString("street")
        .writeString(delivery.street)
        .writeString("city")
        .writeString(delivery.city)
        .writeString("zip")
        .writeString(delivery.zip)
        .writeString("country")
        .writeString(delivery.country)
        .writeMapClose(): Unit

    private def writeItem(writer: Writer, item: Item): Unit =
      writer
        .writeMapOpen(4)
        .writeString("sku")
        .writeString(item.sku)
        .writeString("title")
        .writeString(item.title)
        .writeString("quantity")
        .writeInt(item.quantity)
        .writeString("price")
        .writeDouble(item.price)
        .writeMapClose(): Unit

    private def readDelivery(reader: Reader): Delivery =
      var street  = ""
      var city    = ""
      var zip     = ""
      var country = ""
      eachField(reader) {
        case "street"  => street = reader.readString()
        case "city"    => city = reader.readString()
        case "zip"     => zip = reader.readString()
        case "country" => country = reader.readString()
        case _         => reader.skipElement()
      }
      Delivery(street, city, zip, country)
    end readDelivery

    private def readItem(reader: Reader): Item =
      var sku      = ""
      var title    = ""
      var quantity = 0
      var price    = 0.0
      eachField(reader) {
        case "sku"      => sku = reader.readString()
        case "title"    => title = reader.readString()
        case "quantity" => quantity = reader.readInt()
        case "price"    => price = reader.readDouble()
        case _          => reader.skipElement()
      }
      Item(sku, title, quantity, price)
    end readItem

    private inline def eachField(reader: Reader)(inline read: String => Unit): Unit =
      var left = reader.readMapHeader()
      while left > 0 do
        read(reader.readString())
        left -= 1

    private inline def list[A](reader: Reader)(inline element: A): List[A] =
      val builder = List.newBuilder[A]
      var left    = reader.readArrayHeader()
      while left > 0 do
        builder += element
        left -= 1
      builder.result()

  end HandWritten

end Order
