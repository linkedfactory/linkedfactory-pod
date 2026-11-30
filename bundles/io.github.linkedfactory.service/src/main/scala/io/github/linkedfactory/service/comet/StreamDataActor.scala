/*
 * Copyright (c) 2022 Fraunhofer IWU.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.linkedfactory.service.comet

import io.github.linkedfactory.core.kvin.{Kvin, KvinListener, KvinTuple}
import io.github.linkedfactory.service.Data
import net.enilink.komma.core.{URI, URIs}
import net.enilink.platform.lift.util.Globals
import net.liftweb.common.Full
import net.liftweb.http.{CometActor, RenderOut, S}
import net.liftweb.http.js.JE.JsRaw
import net.liftweb.http.js.JsCmds.{Noop, OnLoad, Script, jsExpToJsCmd}
import org.json4s._
import org.json4s.native.JsonMethods.{compact, render as renderJson}
import org.json4s.JsonDSL._
import net.liftweb.util.Helpers.{intToTimeSpanBuilder, tryo}
import net.liftweb.util.Schedule

import java.util
import java.util.TreeSet
import java.util.concurrent.ScheduledFuture
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.compiletime.uninitialized

/**
 * A comet actor that streams updates of time series data to clients via DOM events 'stream-init' and 'stream-update'.
 */
class StreamDataActor extends CometActor with KvinListener {
  /**
   * Stores the point of time the property was read the last time.
   */
  class PropertyInfo {
    var lastTimestamp = 0L
  }

  implicit val formats: Formats = DefaultFormats

  override def dontCacheRendering = true

  val DEFAULT_LIMIT = 100

  var limit = 0

  @volatile var future: ScheduledFuture[?] = uninitialized
  var changedItems = mutable.Set.empty[(URI, URI)]

  var itemsOrPatterns = Set.empty[URI]
  var properties: Option[List[URI]] = None
  var prefixes: util.TreeSet[String] = uninitialized
  var items = mutable.Map.empty[URI, mutable.Map[URI, PropertyInfo]]
  var context = Kvin.DEFAULT_CONTEXT

  override def lifespan = Full(5.second)

  private def trimStar(uri: URI) = uri.trimSegments(1).appendSegment("")

  /**
   * Expand prefixes into real data points
   */
  def computeItems(kvin: Kvin, context: URI, urisOrPatterns: Iterable[URI]): List[URI] = urisOrPatterns.flatMap {
    case uri if uri.lastSegment == "**" => {
      val prefix = trimStar(uri)
      kvin.descendants(prefix, context).toList.asScala
    }
    // convert to relative URI
    case uri if "r".equals(uri.scheme()) => Some(URIs.createURI(uri.toString.substring(2)))
    case uri => Some(uri)
  }.toList

  private def propertyInfos(item: URI) = items.getOrElseUpdate(item, mutable.Map.empty[URI, PropertyInfo])

  /**
   * The JSON object of a value, with the nanoseconds only if there are any.
   */
  private def valueJson(e: KvinTuple): JObject = {
    val nanos = if (e.nanos != 0) List(JField("nanos", JInt(e.nanos))) else Nil
    JObject(JField("time", JInt(e.time)) :: nanos ::: List(JField("seqNr", Extraction.decompose(e.seqNr)),
      JField("value", Extraction.decompose(e.value))))
  }

  private def propertyInfo(property: URI, propertyInfos: mutable.Map[URI, PropertyInfo]) = propertyInfos.getOrElseUpdate(property, new PropertyInfo)

  override def render: RenderOut = {
    val jsCmd = Data.kvin map { kvin =>
      // fetches data via batch API
      val tuples = kvin.fetch(items.keys.toList.asJava, properties.map(_.asJava) getOrElse Nil.asJava, context,
        KvinTuple.TIME_MAX_VALUE, 0L, limit, 0L, null)
      val itemsJson = tuples.toList.asScala.groupBy(t => t.item).map { case (item, propertyValues) =>
        val propertyInfos = items(item)
        val propertyValuesJson = propertyValues.groupBy(t => t.property).map { case (property, values) =>
          val pInfo = propertyInfo(property, propertyInfos)
          var timestamp = pInfo.lastTimestamp
          val field = JField(property.toString, JArray(
            values.map { e =>
              timestamp = timestamp.max(e.time)
              valueJson(e)
            }.toList))
          // update time stamp for last query
          pInfo.lastTimestamp = timestamp + 1
          field
        }.toList
        JField(item.toString, JObject(propertyValuesJson))
      }.toList
      OnLoad(triggerCmd("stream-init", compact(renderJson(JObject(itemsJson)))))
    }
    Script(jsCmd.getOrElse(Noop))
  }

  override protected def localSetup(): Unit = {
    context = Data.currentModel.map(_.getURI).openOr(Kvin.DEFAULT_CONTEXT)
    limit = attributes.get("limit").map(_.toInt).getOrElse(DEFAULT_LIMIT)
    itemsOrPatterns = attributes.get("items").map(_.split("\\s+").filter(_.nonEmpty).map(URIs.createURI(_, true)))
      .filter(_.nonEmpty).map(_.toSet).getOrElse {
      throw new IllegalArgumentException("Missing 'items' attribute.")
    }
    // collect URIs in the form of http://example.org/items/**
    itemsOrPatterns.foreach { uri =>
      if (uri.lastSegment == "**") {
        if (prefixes == null) prefixes = new util.TreeSet[String]()
        prefixes.add(trimStar(uri).toString)
      }
    }
    properties = attributes.get("properties").map {
      _.split("\\s+").flatMap { s => tryo(URIs.createURI(s)) }.toList
    }
    Data.kvin.map { kvin =>
      items = mutable.Map((computeItems(kvin, context, itemsOrPatterns).map {
        (_, mutable.Map.empty[URI, PropertyInfo])
      })*)
      kvin.addListener(this)
    }
  }

  override protected def localShutdown(): Unit = {
    Data.kvin.map(_.removeListener(this))
  }

  override def entityCreated(item: URI): Unit = {
  }

  override def valueAdded(item: URI, property: URI, ctx: URI, time: Long, seqNr: Long, value: Any): Unit = {
    var trackedItem = items.contains(item)
    if (!trackedItem && prefixes != null && {
      val prefix = prefixes.floor(item.toString)
      prefix != null && item.toString.startsWith(prefix)
    }) {
      trackedItem = true
    }
    if (trackedItem) {
      changedItems.add(item, property)
      if (future == null) synchronized {
        if (future == null) future = Schedule.schedule(this, "update", 1.second)
      }
    }
  }

  override def lowPriority: PartialFunction[Any, Unit] = {
    case "update" => {
      synchronized {
        future = null
      }
      // create local copy to avoid long synchronized block
      val changedItemsLocal = changedItems.synchronized {
        val copy = changedItems.toList
        changedItems.clear()
        copy
      }
      // query only the changed items and properties
      val data = changedItemsLocal.groupBy(_._1) flatMap {
        case (item, properties) =>
          val propInfos = propertyInfos(item)
          val itemData = properties.flatMap {
            case (_, property) =>
              val propInfo = propertyInfo(property, propInfos)
              var timestamp = propInfo.lastTimestamp

              val propData = Data.kvin.map(_.fetch(item, property, context, KvinTuple.TIME_MAX_VALUE, timestamp, 100, 0L, null)
                .iterator.asScala.map { e =>
                timestamp = timestamp.max(e.time)
                valueJson(e)
              }.toList)
              propData.map { data  =>
                propInfo.lastTimestamp = timestamp + 1
                List(JField(property.toString, JArray(data)))
              }.getOrElse(Nil)
          }
          if (itemData.isEmpty) Nil else List(JField(item.toString, itemData.toList))
      }
      partialUpdate(triggerCmd("stream-update", compact(renderJson(JObject(data.toList)))))
    }
  }

  def triggerCmd(event: String, data: String): net.liftweb.http.js.JsCmd = {
    JsRaw("""$(document).trigger('""" + event + """', [""" + data + """])""")
  }
}
