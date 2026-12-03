package io.github.linkedfactory.service

import net.enilink.komma.core.{IReference, URI}
import net.enilink.komma.model.IModelSet
import net.enilink.platform.core.security.{ISecureModelSet, SecurityUtil}
import net.enilink.vocab.acl.WEBACL

import java.util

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

  private def mayChange(mode: IReference): Boolean =
    WEBACL.MODE_WRITE.equals(mode) || WEBACL.MODE_CONTROL.equals(mode)
}
