package io.github.linkedfactory.service

import net.enilink.komma.core.{IReference, URI}
import net.enilink.komma.model.{IModel, IModelSet}
import net.enilink.platform.core.security.{ISecureModelSet, SecurityUtil}
import net.enilink.vocab.acl.WEBACL

import java.util
import java.util.concurrent.ConcurrentHashMap
import java.util.function.Predicate

/**
 * Decides with the Web ACL rules of a model whether agents may access the measurements
 * stored with the model as context.
 */
object KvinAccess {
  enum Operation {
    case Read, Append, Delete
  }

  /**
   * Appending accepts any write mode, since it does not change existing values.
   * Deleting needs <code>acl:Write</code> or <code>acl:Control</code>.
   * Model sets without access control allow everything.
   */
  def isAllowed(modelSet: IModelSet, model: URI, agents: util.Collection[URI], operation: Operation): Boolean =
    modelSet match {
      case sms: ISecureModelSet => operation match {
        case Operation.Read => SecurityUtil.isReadableBy(sms, model, agents)
        case Operation.Append => SecurityUtil.writeModeFor(sms, model, agents) != null
        case Operation.Delete => mayChange(SecurityUtil.writeModeFor(sms, model, agents))
      }
      case _ => true
    }

  /**
   * A test for the contexts whose measurements the agents may read. It may be used in other threads than the
   * one that created it, for example by asynchronous parts of a SPARQL query, and remembers its results.
   */
  def readableContexts(modelSet: IModelSet, agents: util.Collection[URI]): Predicate[URI] = {
    val results = new ConcurrentHashMap[URI, java.lang.Boolean]
    context => results.computeIfAbsent(context, c => {
      val uow = modelSet.getUnitOfWork
      uow.begin()
      try Boolean.box(isAllowed(modelSet, c, agents, Operation.Read)) finally uow.end()
    }).booleanValue
  }

  /** The contexts of a model and its imports, which are the default graphs of SPARQL queries to this model. */
  def withImports(model: IModel): util.Set[URI] = {
    val uow = model.getModelSet.getUnitOfWork
    uow.begin()
    try {
      val contexts = new util.HashSet[URI](model.asInstanceOf[IModel.Internal].getModuleClosure.getReadableGraphs)
      contexts.add(model.getURI)
      contexts
    } finally uow.end()
  }

  private def mayChange(mode: IReference): Boolean =
    WEBACL.MODE_WRITE.equals(mode) || WEBACL.MODE_CONTROL.equals(mode)
}
