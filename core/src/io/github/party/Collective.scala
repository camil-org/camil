package io.github.party

import scala.concurrent.ExecutionContext
import scala.concurrent.duration.FiniteDuration
import scala.collection.mutable
import scala.caps.Stateful

import io.github.party.peers.Peers.{ PeerTag, TiedManyWith }
import io.github.party.signal.Signal
import io.github.party.signal.Signal.signalBuilder
import io.github.party.placement.{ Placement, PeerScope }
import io.github.party.placement.PlacementType.on
import io.github.party.network.{ Network, Identifier }
import scala.caps.SharedCapability

sealed trait VM extends Stateful, SharedCapability:
  type ValueTree = Map[String, Any]
  type Path = String
  type DeviceId: Ordering

  private var context: Map[Path, Map[DeviceId, Any]] = Map.empty
  private val messages = mutable.Map.empty[Path, Any]
  private val state = mutable.Map.empty[Path, Any]

  private val stack = mutable.Stack.empty[InvocationCoordinate]
  private val trace = mutable.Map.empty[Path, Int]

  private case class InvocationCoordinate(key: String, invocationCount: Int):
    override def toString(): String = s"$key#$invocationCount"

  def deviceId: DeviceId

  def align(token: String): Unit =
    val invocationCount = trace.get(currentPath).map(_ + 1).getOrElse(0)
    stack.push(InvocationCoordinate(token, invocationCount))

  def dealign(): Unit =
    if stack.nonEmpty then
      val coord = stack.pop()
      trace.update(currentPath, coord.invocationCount)
    else throw new RuntimeException("Dealign called without a matching align")

  def currentPath: Path = stack.reverse.mkString("/")

  def setStateAt[V](path: Path, value: V): Unit = state.update(path, value)
  def getStateAt[V](path: Path): Option[V] = state.get(path).map(_.asInstanceOf[V])
  def getState: Map[Path, Any] = state.toMap

  def neighborValuesAt[V](path: Path): Map[DeviceId, V] = 
    context.get(path)
      .map(_.view.mapValues(_.asInstanceOf[V]).toMap)
      .getOrElse(Map.empty)

  def setValueAt[V](path: Path, value: V): Unit = messages.update(path, value)

  def outbound: ValueTree = messages.toMap

  update def prepareInbound(neighborsValueTrees: Map[DeviceId, ValueTree], prevState: Map[Path, Any]): Unit =
    resetVm()
    state ++= prevState
    context = Map.empty
    neighborsValueTrees.foreach: (neighborId, valueTree) =>
      valueTree.foreach: (path, value) =>
        val pathMap = context.getOrElse(path, Map.empty[DeviceId, Any])
        context = context + (path -> (pathMap + (neighborId -> value)))

  update private def resetVm(): Unit =
    context = Map.empty
    messages.clear()
    state.clear()
    stack.clear()
    trace.clear()

trait Field[DeviceId, +V]:
  def apply(id: DeviceId): Option[V]
  def withoutSelf: Map[DeviceId, V]
  def map[U](f: V -> U): Field[DeviceId, U]
  def localValue: V
  def combine[A, B](that: Field[DeviceId, A])(f: (V, A) -> B): Field[DeviceId, B]

object Field:
  extension [DeviceId, N: Numeric](field: Field[DeviceId, N])
    def sum: N = field.withoutSelf.values.fold(field.localValue)(Numeric[N].plus)
    def sumWithoutSelf(default: N): N = field.withoutSelf.values.fold(default)(Numeric[N].plus)
    def max: N = field.maxWithoutSelf(field.localValue)
    def maxWithoutSelf(default: N): N = field.withoutSelf.values.fold(default)(Numeric[N].max)
    def min: N = field.minWithoutSelf(field.localValue)
    def minWithoutSelf(default: N): N = field.withoutSelf.values.fold(default)(Numeric[N].min)
    def +[U >: N: Numeric](that: Field[DeviceId, U]): Field[DeviceId, U] = field.combine(that)(Numeric[U].plus)
    def -[U >: N: Numeric](that: Field[DeviceId, U]): Field[DeviceId, U] = field.combine(that)(Numeric[U].minus)
    def *[U >: N: Numeric](that: Field[DeviceId, U]): Field[DeviceId, U] = field.combine(that)(Numeric[U].times)

trait Collective extends Multiparty:
  def rep[V](using vm: VM)(initial: V)(evolution: V ->{this, vm} V): V
  def nbr[V](using vm: VM)(value: V): Field[vm.DeviceId, V]
  def branch[V](using vm: VM)(condition: Boolean)(trueBranch: ->{this, vm} V)(falseBranch: ->{this, vm} V): V
  def mux[V](using VM)(condition: Boolean)(trueValue: V)(falseValue: V): V

object Collective:
  def rep[V](using c: Collective, vm: VM)(initial: V)(evolution: V ->{c, vm} V): V = c.rep(initial)(evolution)
  def nbr[V](using c: Collective, vm: VM)(value: V): Field[vm.DeviceId, V] = c.nbr(value)
  def branch[V](using c: Collective, vm: VM)(condition: Boolean)(trueBranch: ->{c, vm} V)(falseBranch: ->{c, vm} V): V = 
    c.branch(condition)(trueBranch)(falseBranch)
  def mux[V](using c: Collective, vm: VM)(condition: Boolean)(trueValue: V)(falseValue: V): V = c.mux(condition)(trueValue)(falseValue)

  def apply[P <: TiedManyWith[P]: PeerTag](using
    n: Network,
    p: Placement,
    c: Collective,
    ec: ExecutionContext
  )[V](round: FiniteDuration)(program: VM { type DeviceId = n.PeerAddress } ?->{c} V): Signal[V] on P = on[P]:
    type LocalVM = VM { type DeviceId = n.PeerAddress }
    given vm: (LocalVM^) = new VM:
      type DeviceId = n.PeerAddress
      override def deviceId = n.peerAddress
    val scopeId = summon[PeerScope[P]].id
    val key: Identifier = scopeId.copy(namespace = Some("collective"), metadata = Map("valuetree" -> "true"))
    signalBuilder: signal =>
      while true do
        val neighbors = n.reachablePeersOf[P]
        val neighborValues = neighbors
          .map(neighbor => neighbor -> n.retrieveValueTree[P, vm.ValueTree](neighbor, key))
          .collect { case (neighbor, Some(valueTree)) => neighbor -> valueTree }
          .toMap
        vm.prepareInbound(neighborValues, vm.getState)
        val result = program(using vm)
        val outboundValueTree = vm.outbound
        neighbors.foreach(neighbor => n.storeValueTree[P, vm.ValueTree](neighbor, key, outboundValueTree))
        signal.emit(result)
        Thread.sleep(round.toMillis)
