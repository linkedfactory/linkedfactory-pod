package io.github.linkedfactory.service.test

import com.google.inject.Guice
import io.github.linkedfactory.core.rdf4j.ContextProvider
import io.github.linkedfactory.core.rdf4j.fts.{FtsFederatedServiceResolver, FtsSail}
import io.github.linkedfactory.core.rdf4j.fts.config.{FtsSailConfig, FtsSailFactory}
import io.github.linkedfactory.service.KvinAccess
import io.github.linkedfactory.service.KvinAccess.Operation
import net.enilink.komma.core.{IReference, KommaModule, LinkedHashGraph, URI, URIs}
import net.enilink.komma.model.{IModelSet, IModelSetFactory, MODELS, ModelPlugin, ModelSetModule}
import net.enilink.platform.core.security.{ISecureEntity, SecureEntitySupport, SecureModelSetSupport, SecurityUtil}
import net.enilink.platform.security.auth.AuthModule
import net.enilink.vocab.acl.{Authorization, WEBACL}
import net.enilink.vocab.foaf.Agent
import net.enilink.vocab.rdf.RDF
import net.enilink.vocab.rdfs
import org.eclipse.rdf4j.repository.sail.SailRepository
import org.eclipse.rdf4j.sail.memory.MemoryStore
import org.junit.Assert.{assertEquals, assertFalse, assertTrue}
import org.junit.rules.TemporaryFolder
import org.junit.{After, Before, Rule, Test}

import java.security.PrivilegedAction
import java.util
import java.util.concurrent.Executors
import java.util.function.Predicate
import javax.security.auth.Subject

class KvinAccessTest {
  private val model = URIs.createURI("http://example.org/model")
  private val reader = SecurityUtil.usernameToUri("reader")
  private val appender = SecurityUtil.usernameToUri("appender")
  private val writer = SecurityUtil.usernameToUri("writer")
  private val stranger = SecurityUtil.usernameToUri("stranger")
  private val readers = URIs.createURI("enilink:group:Partner.A.Read")

  private var modelSet: IModelSet = null

  @Rule
  def folder: TemporaryFolder = temporaryFolder
  private val temporaryFolder = new TemporaryFolder()

  private def createModelSet(secure: Boolean, includeUnnamedGraph: Boolean = false): IModelSet = {
    val module = ModelPlugin.createModelSetModule(getClass.getClassLoader)
    module.includeModule(new AuthModule)
    if (includeUnnamedGraph) module.addReadableGraph(null)
    if (secure) {
      module.addBehaviour(classOf[SecureModelSetSupport])
      module.addConcept(classOf[ISecureEntity])
      module.addBehaviour(classOf[SecureEntitySupport])
    }
    val factory = Guice.createInjector(new ModelSetModule(module)).getInstance(classOf[IModelSetFactory])
    val config = new LinkedHashGraph
    val msUri = URIs.createURI("test:modelSet")
    config.add(msUri, RDF.PROPERTY_TYPE, MODELS.TYPE_MODELSET)
    config.add(msUri, RDF.PROPERTY_TYPE, MODELS.NAMESPACE_URI.appendLocalPart("MemoryModelSet"))
    config.add(msUri, MODELS.NAMESPACE_URI.appendLocalPart("inference"), false)
    val ms = factory.createModelSet(msUri, config)
    ms.createModel(model)
    ms
  }

  private def grant(agent: URI, modes: IReference*): Unit = grantFor(model, agent, modes *)

  private def grantFor(target: URI, agent: URI, modes: IReference*): Unit = {
    val em = modelSet.getMetaDataManager
    val auth = em.create(classOf[Authorization])
    auth.setAclAccessTo(em.find(target, classOf[rdfs.Resource]))
    auth.setAclAgent(em.find(agent, classOf[Agent]))
    modes.foreach(mode => auth.getAclMode.add(em.find(mode, classOf[rdfs.Class])))
  }

  private def allowed(operation: Operation, agents: URI*): Boolean =
    KvinAccess.isAllowed(modelSet, model, util.List.of(agents *), operation)

  @Before
  def setUp(): Unit = {
    modelSet = createModelSet(secure = true)
    grant(reader, WEBACL.MODE_READ)
    grant(appender, WEBACL.MODE_APPEND)
    grant(writer, WEBACL.MODE_WRITE)
    grant(readers, WEBACL.MODE_READ)
  }

  @After
  def tearDown(): Unit = modelSet.dispose()

  @Test
  def readNeedsRead(): Unit = {
    assertTrue(allowed(Operation.Read, reader))
    assertFalse(allowed(Operation.Read, appender))
    assertFalse(allowed(Operation.Read, writer))
    assertFalse(allowed(Operation.Read, stranger))
  }

  @Test
  def appendNeedsAWriteMode(): Unit = {
    assertTrue(allowed(Operation.Append, appender))
    assertTrue(allowed(Operation.Append, writer))
    assertFalse(allowed(Operation.Append, reader))
    assertFalse(allowed(Operation.Append, stranger))
  }

  @Test
  def deleteNeedsWrite(): Unit = {
    assertTrue(allowed(Operation.Delete, writer))
    assertFalse(allowed(Operation.Delete, appender))
    assertFalse(allowed(Operation.Delete, reader))
  }

  @Test
  def groupsGrantTheirRights(): Unit = {
    assertTrue(allowed(Operation.Read, stranger, readers))
    assertFalse(allowed(Operation.Append, stranger, readers))
  }

  @Test
  def readableContextsWorkInOtherThreads(): Unit = {
    val readable = KvinAccess.readableContexts(modelSet, util.List.of(stranger, readers))
    val other = URIs.createURI("http://example.org/other")
    val results = Executors.newSingleThreadExecutor()
    try {
      assertTrue(results.submit(() => readable.test(model)).get())
      assertFalse(results.submit(() => readable.test(other)).get())
    } finally results.shutdown()
  }

  @Test
  def modelSetsWithoutAccessControlAllowEverything(): Unit = {
    modelSet.dispose()
    modelSet = createModelSet(secure = false)
    Operation.values.foreach(operation => assertTrue(allowed(operation, stranger)))
  }

  @Test
  def importedModelsAreIncluded(): Unit = {
    val imported = URIs.createURI("http://example.org/imported")
    val unrelated = URIs.createURI("http://example.org/unrelated")
    modelSet.createModel(imported)
    modelSet.createModel(unrelated)
    Subject.doAs(SecurityUtil.SYSTEM_USER_SUBJECT, (() =>
      modelSet.getModel(model, false).addImport(imported, null)): PrivilegedAction[Unit])

    val contexts = KvinAccess.withImports(modelSet.getModel(model, false))
    assertTrue(contexts.contains(model))
    assertTrue(contexts.contains(imported))
    assertFalse(contexts.contains(unrelated))
  }

  @Test
  def fullTextSearchHandlesUnnamedGraphInRealModelClosure(): Unit = {
    modelSet.dispose()
    modelSet = createModelSet(secure = true, includeUnnamedGraph = true)
    grant(reader, WEBACL.MODE_READ)
    val imported = URIs.createURI("http://example.org/imported")
    val secret = URIs.createURI("http://example.org/secret")
    val unrelated = URIs.createURI("http://example.org/unrelated")
    modelSet.createModel(imported)
    modelSet.createModel(secret)
    modelSet.createModel(unrelated)
    grantFor(imported, reader, WEBACL.MODE_READ)
    grantFor(unrelated, reader, WEBACL.MODE_READ)
    Subject.doAs(SecurityUtil.SYSTEM_USER_SUBJECT, (() => {
      modelSet.getModel(model, false).addImport(imported, null)
      modelSet.getModel(model, false).addImport(secret, null)
    }): PrivilegedAction[Unit])

    val closure = KvinAccess.withImports(modelSet.getModel(model, false))
    assertTrue(closure.contains(null))
    assertTrue(closure.contains(model))
    assertTrue(closure.contains(imported))
    assertTrue(closure.contains(secret))
    assertFalse(closure.contains(unrelated))

    val config = new FtsSailConfig()
    config.setBackend("lucene")
    config.setIndexDir(temporaryFolder.newFolder("fts-index").toString)
    config.setDeliveryMode("sync")
    val sail = new FtsSailFactory().getSail(config).asInstanceOf[FtsSail]
    sail.setBaseSail(new MemoryStore())
    val repository = new SailRepository(sail)
    val provider = new ContextProvider {
      override def getContext(): URI = model
      override def getQueriedContexts(): util.Set[URI] =
        KvinAccess.withImports(modelSet.getModel(model, false))
      override def getReadableContexts(): Predicate[URI] =
        KvinAccess.readableContexts(modelSet, util.List.of(reader))
    }
    val resolver = new FtsFederatedServiceResolver(sail.getFederatedServiceConfig, provider)
    repository.setFederatedServiceResolver(resolver)
    repository.init()
    try {
      val connection = repository.getConnection
      try {
        val vf = connection.getValueFactory
        val label = vf.createIRI("urn:label")
        for ((name, graph) <- Seq("queried" -> model, "imported" -> imported,
          "secret" -> secret, "unrelated" -> unrelated)) {
          connection.add(vf.createIRI("urn:item:" + name), label, vf.createLiteral("fox"),
            vf.createIRI(graph.toString))
        }
        connection.add(vf.createIRI("urn:item:unnamed"), label, vf.createLiteral("fox"))
        val result = connection.prepareTupleQuery(
          "PREFIX fts: <fts:> SELECT ?s WHERE { SERVICE <fts:> { ?s fts:keywords 'fox' } }").evaluate()
        try {
          val subjects = new util.HashSet[String]()
          while (result.hasNext) subjects.add(result.next().getValue("s").stringValue())
          assertEquals(util.Set.of("urn:item:queried", "urn:item:imported"), subjects)
        } finally result.close()
      } finally connection.close()
    } finally {
      resolver.shutDown()
      repository.shutDown()
    }
  }
}
