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
package io.github.linkedfactory.service

import io.github.linkedfactory.core.kvin.util.{AsyncExtendedIterator, CsvFormatParser, JsonFormatParser, JsonFormatWriter, KvinTupleGroupingIterator}
import io.github.linkedfactory.core.kvin.{Kvin, KvinTuple, Record}
import io.github.linkedfactory.core.rdf4j.FederatedServiceComponent
import io.github.linkedfactory.service.util.LineProtocolParser
import net.enilink.commons.iterator.{IExtendedIterator, NiceIterator}
import net.enilink.komma.core.{URI, URIs}
import net.enilink.platform.core.security.SecurityUtil
import net.enilink.platform.lift.util.{Globals, ModelAccess}
import net.liftweb.common.Box.box2Iterable
import net.liftweb.common.*
import net.liftweb.http.rest.RestHelper
import net.liftweb.http.{DeleteRequest, GetRequest, HeadRequest, InMemoryResponse, JsonResponse, LiftResponse, OkResponse, OutputStreamResponse, PostRequest, Req, S}
import org.json4s.*
import org.json4s.native.JsonMethods.{compact, render as renderJson}
import org.json4s.JsonDSL.*
import net.liftweb.util.Helpers.*
import org.apache.commons.csv.{CSVFormat, CSVPrinter}

import java.io.{InputStream, OutputStream, OutputStreamWriter}
import java.text.SimpleDateFormat
import java.util
import java.util.Date
import scala.jdk.CollectionConverters.*

/**
 * @param currentStore the store, or none while it is not available yet
 */
class KvinService(path: List[String], currentStore: () => Option[Kvin]) extends RestHelper with Loggable {
  def this(path: List[String], store: Kvin) = this(path, () => Some(store))

  val MAX_LIMIT = 500000

  // only used after serve has checked that the store is available
  private def store: Kvin = currentStore().getOrElse(throw new IllegalStateException("The value store is not available."))
  private val CSV_GROUPING_WINDOW_SIZE = 6000
  val valueProperty: URI = URIs.createURI("value")

  val CORS_HEADERS: List[(String, String)] = ("Access-Control-Allow-Origin", "*") :: ("Access-Control-Allow-Credentials", "true") :: //
    ("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS") :: //
    ("Access-Control-Allow-Headers", "*") :: Nil

  protected def responseHeaders: List[(String, String)] = CORS_HEADERS ::: S.getResponseHeaders(Nil)

  protected object FailureResponse {
    def apply(msg: String): LiftResponse = createErrorResponse(400, "INVALID_PAYLOAD", msg)
  }

  protected def createErrorResponse(status: Int, code: String, message: String, details: Box[String] = Empty,
                                    headers: List[(String, String)] = Nil): LiftResponse = {
    val body = details.filter(_.nonEmpty).map { d =>
      ("code" -> code) ~ ("message" -> message) ~ ("details" -> d)
    } openOr {
      ("code" -> code) ~ ("message" -> message)
    }
    JsonResponse(body, headers ::: responseHeaders, S.responseCookies, status)
  }

  /**
   * Unreadable models are answered like missing ones, so that the response doesn't reveal which models exist.
   */
  protected def denialResponse(denial: ModelAccess.Denial, model: URI): LiftResponse = denial match {
    case ModelAccess.Denial.Unauthorized =>
      createErrorResponse(401, "UNAUTHORIZED", "Log in to access model " + model + ".",
        headers = List(ModelAccess.AuthenticateChallenge))
    case ModelAccess.Denial.NotFound =>
      createErrorResponse(400, "INVALID_MODEL", "The 'model' parameter references a non-existing model. " +
        "Please use a valid model URI or omit the parameter to use the default model.")
    case other => ModelAccess.response(other, model, responseHeaders)
  }

  protected def createSuccessResponse(code: String = "OK", message: Box[String] = Empty, data: JObject = JObject(Nil)): LiftResponse = {
    val baseFields = List(
      JField("success", JBool(true)),
      JField("status", JInt(200)),
      JField("code", JString(code))
    ) ::: message.map(m => JField("message", JString(m))).toList
    JsonResponse(JObject(baseFields ::: data.obj), responseHeaders, S.responseCookies, 200)
  }

  private def withServerErrorResponse(code: String)(f: => LiftResponse): LiftResponse = {
    try {
      f
    } catch {
      case e: Exception =>
        logger.error(s"Request failed with code $code", e)
        createErrorResponse(500, code, "Internal server error", Full(Option(e.getMessage).getOrElse(e.getClass.getSimpleName)))
    }
  }

  protected def csvResponse_?(r: Req): Boolean = {
    S.param("type").exists(_ == "text/csv") ||
      (r.weightedAccept.exists(_.matches("text" -> "csv")) && !r.acceptsStarStar) ||
      (r.weightedAccept.isEmpty || r.acceptsStarStar) && r.path.suffix.equalsIgnoreCase("csv")
  }

  protected def responseType(r: Req): Box[String] = {
    S.param("type") or {
      if (jsonResponse_?(r)) Full("application/json")
      else if (csvResponse_?(r)) Full("text/csv")
      else Empty
    }
  }

  protected def createJsonResponse(json: JValue): LiftResponse = JsonResponse(json, responseHeaders, S.responseCookies, 200)

  serve(path prefix {
    // check if model parameter is valid; other paths under the prefix belong to the web interface
    case req if isApiPath(req.path.partPath) && S.param("model").isDefined && Globals.contextModel.vend.isEmpty =>
      denialResponse(ModelAccess.missing(req, Globals.contextModelSet.vend.toOption),
        S.param("model").flatMap(m => tryo(URIs.createURI(m))).openOr(contextModelUri))
    case req if isApiPath(req.path.partPath) && !isAllowed(requiredOperation(req)) =>
      if (isAllowed(Some(KvinAccess.Operation.Read))) {
        createErrorResponse(403, "FORBIDDEN", "You don't have permissions to change the measurements of " +
          contextModelUri + ".")
      } else denialResponse(ModelAccess.denial(req), contextModelUri)
    // support OPTIONS requests
    case list Options req if isApiPath(list) =>
      InMemoryResponse(Array(), responseHeaders, S.responseCookies, 200)
    case req if isApiPath(req.path.partPath) && currentStore().isEmpty =>
      createErrorResponse(503, "STORE_UNAVAILABLE", "The value store is not available yet. Please try again later.")
    case list Get req if list.endsWith("values" :: Nil) => serveValues(list, responseType(req))
    case list Post req if list.endsWith("values" :: Nil) &&
      req.contentType.exists(_ == "application/x-www-form-urlencoded") => serveValues(list, responseType(req))
    case list Post req if list.endsWith("values" :: Nil) =>
      val result = req.contentType match {
        case Full("application/influxdb-line") =>
          req.rawInputStream.flatMap(saveLineValues(_, path ++ list.dropRight(1), System.currentTimeMillis))
        case Full("text/csv") =>
          req.rawInputStream.flatMap(saveCsvValues(_, path ++ list.dropRight(1), System.currentTimeMillis))
        case _ =>
          req.rawInputStream.flatMap(saveJsonValues(_, path ++ list.dropRight(1), System.currentTimeMillis))
      }
      result match {
        case Failure(msg, _, _) => FailureResponse(msg)
        case _ => OkResponse()
      }
    case list Get _ if list.endsWith("properties" :: Nil) =>
      withServerErrorResponse("PROPERTIES_QUERY_FAILED") {
        createJsonResponse(getProperties(path ++ list.dropRight(1)))
      }
    case list Get _ if list.endsWith("**" :: Nil) =>
      withServerErrorResponse("DESCENDANTS_QUERY_FAILED") {
        createJsonResponse(getDescendants(path ++ list.dropRight(1)))
      }

    case list Delete _ if list == "values" :: Nil && isContextOnlyRequest =>
      withServerErrorResponse("DELETE_CONTEXT_FAILED") {
        deleteContext()
      }
    case list Delete _ if list.endsWith("values" :: Nil) =>
      withServerErrorResponse("DELETE_VALUES_FAILED") {
        createJsonResponse(deleteValues(path ++ list.dropRight(1)))
      }
    // case list Get _ => // TODO return RDF description
  })

  protected def serveValues(path: List[String], contentType: Box[String]): LiftResponse = {
    val limit = S.param("limit") flatMap (v => tryo(v.toLong)) filter (_ > 0) openOr 10000L

    if (limit > MAX_LIMIT) {
      createErrorResponse(400, "LIMIT_TOO_LARGE", "The maximum limit is " + MAX_LIMIT + ". Please use multiple request if you require more data points.")
    } else {
      def filename(defaultExt: String) = S.param("filename") openOr "values." + defaultExt

      val formatDate: Long => String = {
        S.param("dateformat").map { f =>
          val timezoneoffset = S.param("timezoneoffset").map(_.toInt) openOr 0
          val formatter = new SimpleDateFormat(f)
          (timestamp: Long) => {
            val adjustedTime = timestamp - 60000 * timezoneoffset
            formatter.format(new Date(adjustedTime))
          }
        } openOr {
          // the following does not work for some reason with Scala 2.13
          // (ts : Long) => ts.toString
          def toString(ts: Long) = ts.toString

          toString
        }
      }

      def recordToJson(r: Record): JObject = JObject(r.iterator().asScala.map { e =>
        JField(e.getProperty.toString, e.getValue match {
          case r: Record => recordToJson(r)
          case uri: URI => JObject(JField("@id", uri.toString))
          case other => Extraction.decompose(other)
        })
      }.toList)

      // fast path to avoid value->JSON->string conversion for simple types
      def value2Str(value: Any, quoteStrings: Boolean = true): String = value match {
        case null => "null"
        case b: Boolean => b.toString
        case n: Number => n.toString
        case uri: URI => compact(renderJson(JObject(JField("@id", uri.toString))))
        case x: JValue => compact(renderJson(x))
        case e: Record => compact(renderJson(recordToJson(e)))
        case a: Array[?] => a.view.map(value2Str(_, quoteStrings)).mkString("[", ",", "]")
        case other if quoteStrings => compact(renderJson(JString(other.toString)))
        case other => other.toString
      }

      val response = contentType map {
        case "application/json" =>
          val values = getValues(path ++ path.dropRight(1), limit)
          // { "item" : { "property1" : [ { "time" : 123, "nanos" : 500, "seqNr" : 2, "value" : 1.3 } ], "property2" : [ { "time" : 123, "seqNr" : 5, "value" : 3.2 } ] } }
          val streamer = (os: OutputStream) => {
            val writer = new JsonFormatWriter(os, false)
            try {
              values.forEach(writer.writeTuple(_))
            } catch {
              case e: Exception => logger.error("Error while writing JSON data", e)
            } finally {
              try {
                values.close()
              } finally {
                writer.close()
                os.close()
              }
            }
          }
          OutputStreamResponse(streamer, -1, ("Content-Type", "application/json; charset=utf-8") ::
            ("Content-Disposition", s"""inline; filename=${filename("json")}""") :: responseHeaders, S.responseCookies, 200)
        case "text/csv" =>
          // { "item" : { "property1" : [ { "time" : 123, "nanos" : 500, "seqNr" : 2, "value" : 1.3 } ], "property2" : [ { "time" : 123, "seqNr" : 5, "value" : 3.2 } ] } }
          // TODO find solution to not materialize everything as map
          val valuesMap = getValuesMap(path ++ path.dropRight(1), limit)
          val streamer = (os: OutputStream) => {
            val streamWriter = new OutputStreamWriter(os)
            val csvFormat = CSVFormat.EXCEL
            val csvPrinter = new CSVPrinter(streamWriter, csvFormat)

            // either use supplied properties or properties retrieved from database
            val propertiesParam = Some(uriParams("property", "properties").map(_.toString)).filter(_.nonEmpty)

            val itemProperties = valuesMap.map(v => {
              (propertiesParam getOrElse v._2.keySet.toList.sorted).map((v._1, _))
            }).flatten.toList

            // print header row
            csvPrinter.printRecord(("time" :: itemProperties.map(p => s"<${p._1}>@<${p._2}>")).asJava)

            var itemData = valuesMap.flatMap(v => {
              val ps = propertiesParam getOrElse v._2.keySet.toList.sorted
              ps.flatMap(p => v._2.get(p).map(it => (if (it.hasNext) it.next() else null, it)))
            })

            val ordering: Ordering[KvinTuple] = (a: KvinTuple, b: KvinTuple) => {
              // compare first by time and nanoseconds and then by seqNr
              val diffTime = KvinTuple.compareTime(a, b)
              if (diffTime != 0) diffTime else Integer.compare(a.seqNr, b.seqNr)
            }
            var finished = false
            while (!finished) {
              val nextTuples = itemData.keys.filter(_ != null)
              val maxTuple = if (nextTuples.isEmpty) null else nextTuples.max(using ordering)
              if (maxTuple != null) {
                // print the row, properties without values at row timestamp stay unset
                csvPrinter.printRecord((formatDate(maxTuple.time) :: itemData.map(d => {
                  if (d._1 != null && ordering.compare(maxTuple, d._1) == 0 && d._1.value != null) value2Str(d._1.value, false) else null
                }).toList).asJava)

                // select next tuple from iterators
                itemData = itemData.map(d => {
                  if (d._1 != null && ordering.compare(maxTuple, d._1) == 0) {
                    val it = d._2
                    val next = if (it.hasNext) it.next() else {
                      it.close()
                      null
                    }
                    (next, if (next != null) it else null)
                  } else d
                })
              } else {
                finished = true
              }
            }

            csvPrinter.close()
          }
          OutputStreamResponse(streamer, -1, ("Content-Type", "text/csv; charset=utf-8") ::
            ("Content-Disposition", s"""inline; filename=${filename("csv")}""") :: responseHeaders, S.responseCookies, 200)
        case _ => createErrorResponse(400, "UNSUPPORTED_RESPONSE_TYPE", "Unsupported response type. Use application/json or text/csv.")
      } openOr createErrorResponse(400, "UNSUPPORTED_RESPONSE_TYPE", "Unsupported response type. Use application/json or text/csv.")
      response
    }
  }

  // handle JSON post content
  protected def saveJsonValues(in: InputStream, path: List[String], currentTime: Long): Box[?] = {
    var parentUri = Data.pathToURI(path)
    if (parentUri.lastSegment != "") parentUri = parentUri.appendSegment("")

    try {
      val tuples: IExtendedIterator[KvinTuple] = new JsonFormatParser(in, parentUri)
        .setContext(contextModelUri)
        .parse(currentTime)
      store.put(tuples)
      Empty
    } catch {
      case e: Exception => new Failure(e.getMessage, Full(e), Empty)
    }
  }

  // handle CSV post content
  protected def saveCsvValues(in: InputStream, path: List[String], currentTime: Long): Box[?] = {
    var parentUri = Data.pathToURI(path)
    if (parentUri.lastSegment != "") parentUri = parentUri.appendSegment("")

    try {
      val separator = S.param("separator").map(_.trim).filter(_.nonEmpty).map(_.charAt(0)).getOrElse(',')
      val parser = new CsvFormatParser(parentUri, separator, in)
      parser.setContext(contextModelUri)
      val tuples: IExtendedIterator[KvinTuple] =
        new KvinTupleGroupingIterator(parser.parse(), CSV_GROUPING_WINDOW_SIZE)
      try store.put(tuples) finally tuples.close()
      Empty
    } catch {
      case e: Exception => new Failure(e.getMessage, Full(e), Empty)
    }
  }

  // handle InfluxDB line protocol content
  protected def saveLineValues(is: InputStream, path: List[String], currentTime: Long): Box[?] = {
    var parentUri = Data.pathToURI(path)
    if (parentUri.lastSegment != "") parentUri = parentUri.appendSegment("")

    LineProtocolParser.parseLines(parentUri, contextModelUri, is, currentTime) map (_.foreach { tuple =>
      store.put(tuple)
    })
  }

  /**
   * Returns the IRIs of all occurrences of the given parameters. Each value may hold several
   * whitespace-separated IRIs.
   */
  protected def uriParams(names: String*): List[URI] = names.toList
    .flatMap(S.params)
    .flatMap(_.trim.split("\\s+"))
    .filter(_.nonEmpty)
    .flatMap(s => tryo(URIs.createURI(s)))
    .distinct

  /**
   * Returns the items named by the <code>item</code> and <code>items</code> parameters, or the item
   * of the request path if there are none.
   */
  protected def requestedItems(path: List[String]): List[URI] = uriParams("item", "items") match {
    case Nil => List(Data.pathToURI(path))
    case items => items
  }

  protected def getSingleItem(path: List[String]): URI = S.param("item") flatMap { s => tryo(URIs.createURI(s)) } openOr Data.pathToURI(path)

  protected def getValues(path: List[String], limit: Long): IExtendedIterator[KvinTuple] = {
    val items = requestedItems(path)

    val end = S.param("to") flatMap (v => tryo(v.toLong)) openOr KvinTuple.TIME_MAX_VALUE
    val begin = S.param("from") flatMap (v => tryo(v.toLong)) openOr 0L

    // allow also fractional intervals
    val interval = S.param("interval") flatMap (v => tryo(v.toDouble.longValue)) openOr 0L
    val op = S.param("op") map (_.trim)

    val executorService = FederatedServiceComponent.getExecutorService
    val modelUri = contextModelUri

    val properties = uriParams("property", "properties")

    if (limit > 0 && items.size < 5) {
      // for now only optimize case where few items are
      // for multiple items it may be faster to query as batch
      items.foldLeft(NiceIterator.emptyIterator[KvinTuple]) { (it, item) =>
        val is = util.List.of(item)
        val ps = if (properties.isEmpty) store.properties(item, contextModelUri).toList.asScala else properties
        ps.foldLeft(it) { (it, property) =>
          it.andThen(new AsyncExtendedIterator[KvinTuple](
            () => store.fetch(is, util.List.of(property), modelUri, end, begin, limit, interval, op openOr null),
            () => executorService))
        }
      }
    } else {
      store.fetch(items.asJava, properties.asJava, modelUri, end, begin, limit, interval, op openOr null)
    }
  }

  protected def getValuesMap(path: List[String], limit: Long): Map[String, Map[String, IExtendedIterator[KvinTuple]]] = {
    val items = requestedItems(path)

    val end = S.param("to") flatMap (v => tryo(v.toLong)) openOr KvinTuple.TIME_MAX_VALUE
    val begin = S.param("from") flatMap (v => tryo(v.toLong)) openOr 0L

    // allow also fractional intervals
    val interval = S.param("interval") flatMap (v => tryo(v.toDouble.longValue)) openOr 0L
    val op = S.param("op") map (_.trim)

    val executorService = FederatedServiceComponent.getExecutorService
    val modelUri = contextModelUri

    val properties = uriParams("property", "properties")

    items.map { item =>
      val is = util.List.of(item)
      val ps = if (properties.isEmpty) store.properties(item, contextModelUri).toList.asScala else properties
      val propertyData = ps.map { property =>
        (property.toString, new AsyncExtendedIterator[KvinTuple](
          () => store.fetch(is, util.List.of(property), modelUri, end, begin, limit, interval, op openOr null),
          () => executorService))
      }.toMap
      (item.toString, propertyData)
    }.toMap
  }

  protected def deleteValues(path: List[String]): JObject = {
    val items = requestedItems(path)

    val end = S.param("to") flatMap (v => tryo(v.toLong)) openOr Long.MaxValue
    val begin = S.param("from") flatMap (v => tryo(v.toLong)) openOr 0L

    val requestedProperties = uriParams("property", "properties")
    val deletedRows = items.foldLeft(0L) {
      case (count: Long, item: URI) =>
        val properties = if (requestedProperties.nonEmpty) requestedProperties
        else store.properties(item, contextModelUri).toList.asScala
        count + properties.foldLeft(0L) {
          case (count2: Long, property: URI) =>
            count2 + store.delete(item, property, contextModelUri, end, begin)
        }
    }

    JObject(JField("deleted", deletedRows) :: Nil)
  }

  protected def isAllowed(operation: Option[KvinAccess.Operation]): Boolean = operation.forall { operation =>
    Globals.contextModelSet.vend match {
      case Full(modelSet) => KvinAccess.isAllowed(modelSet, contextModelUri, SecurityUtil.getAgents(), operation)
      case _ => true
    }
  }

  protected def requiredOperation(req: Req): Option[KvinAccess.Operation] = req.requestType match {
    case GetRequest | HeadRequest => Some(KvinAccess.Operation.Read)
    case PostRequest if req.contentType.exists(_ == "application/x-www-form-urlencoded") => Some(KvinAccess.Operation.Read)
    case PostRequest => Some(KvinAccess.Operation.Append)
    case DeleteRequest => Some(KvinAccess.Operation.Delete)
    case _ => None
  }

  protected def isApiPath(list: List[String]): Boolean = list.endsWith("values" :: Nil) ||
    list.endsWith("properties" :: Nil) || list.endsWith("**" :: Nil) || list.endsWith("values" :: "size" :: Nil)

  /**
   * Returns <code>true</code> if the request names a context with the <code>model</code> parameter
   * but selects no items, properties, or time bounds.
   */
  protected def isContextOnlyRequest: Boolean = S.param("model").isDefined &&
    List("item", "items", "property", "properties", "from", "to").forall(S.param(_).isEmpty)

  protected def deleteContext(): LiftResponse = {
    try {
      createJsonResponse(JObject(JField("deleted", store.delete(contextModelUri)) :: Nil))
    } catch {
      case e: UnsupportedOperationException =>
        createErrorResponse(501, "DELETE_CONTEXT_NOT_SUPPORTED",
          "The configured value store does not support deleting a whole context.",
          Full(Option(e.getMessage).getOrElse("")))
    }
  }

  protected def getDescendants(path: List[String]): JArray = {
    val uri = path match {
      // retrieve all items if path is the root path
      case p if p == this.path && S.param("item").isEmpty => URIs.createURI("")
      case p => getSingleItem(p) match {
        case u if u.lastSegment != "" => u.appendSegment("")
        case u => u
      }
    }

    val descendants = store.descendants(uri, contextModelUri).iterator.asScala.map {
      uri => JObject(JField("@id", uri.toString) :: Nil)
    }
    JArray(descendants.toList)
  }

  protected def getProperties(path: List[String]): JArray = {
    val uri = getSingleItem(path)
    val properties = store.properties(uri, contextModelUri).iterator.asScala.map {
      uri => JObject(JField("@id", uri.toString) :: Nil)
    }
    JArray(properties.toList)
  }

  protected def contextModelUri: URI = Data.currentModel.map(_.getURI).openOr(Kvin.DEFAULT_CONTEXT)
}
