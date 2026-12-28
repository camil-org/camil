package io.github.party

import java.util.concurrent.Executors

import scala.concurrent.duration.{ Duration, DurationDouble }
import scala.concurrent.{ Await, ExecutionContext, Future }

import io.github.party.Collective
import io.github.party.CollectiveBuildingBlocks.{ DistanceSensor, S }
import io.github.party.CollectiveExampleSupport.awaitLatest
import io.github.party.distributed.InMemoryNetwork
import io.github.party.handlers.CollectiveHandler
import io.github.party.handlers.PlacementTypeHandler
import io.github.party.network.Network
import io.github.party.network.Network.peerAddress
import io.github.party.network.NetworkError
import io.github.party.peers.Peers.Cardinality.*
import io.github.party.peers.Peers.Peer
import io.github.party.peers.Peers.PeerTag
import io.github.party.placement.PeerScope.take
import io.github.party.placement.Placement
import io.github.party.placement.PlacementType.on
import io.github.party.raise.Raise
import io.github.party.signal.Signal

object LeaderElection:
  given ExecutionContext = ExecutionContext.fromExecutor(Executors.newVirtualThreadPerTaskExecutor())

  type Node <: { type Tie <: Multiple[Node] }

  private val devicePositions = Map(
    "1" -> (0.0, 0.0),
    "2" -> (1.0, 0.0),
    "3" -> (0.0, 1.0),
    "4" -> (5.0, 5.0),
    "5" -> (6.0, 5.0),
  )

  def election(grain: Double)(using Network, Collective, Placement, DistanceSensor): Signal[Boolean] on Node =
    Collective[Node](0.5.second):
      S(grain)

  def leaderElectionApp(using Network, Placement, Collective) =
    given DistanceSensor = NbrSensor.fromDevicePositions(devicePositions)
    val leaderElectionSignal = election(grain = 1.5)
    on[Node]:
      val result = awaitLatest(take(leaderElectionSignal), observationWindow = 5.seconds)
      println(f"[${peerAddress}] $result")

  private def handleProgramForPeer[P <: Peer: PeerTag](net: Network)[V](
      program: (Network, Placement, Collective) ?=> V,
  ): V =
    given Network = net
    given Raise[NetworkError] = Raise.rethrowError
    given Placement = PlacementTypeHandler.handler[P]
    given Collective = CollectiveHandler.handle[P, net.PeerAddress, V]
    program

  def main(args: Array[String]): Unit =
    println("Running Channel collective example...")
    val broker = InMemoryNetwork.broker()
    val node1 = InMemoryNetwork[Node]("1", broker)
    val node2 = InMemoryNetwork[Node]("2", broker)
    val node3 = InMemoryNetwork[Node]("3", broker)
    val node4 = InMemoryNetwork[Node]("4", broker)
    val node5 = InMemoryNetwork[Node]("5", broker)

    val futures = Seq(node1, node2, node3, node4, node5).map: net =>
      Future:
        handleProgramForPeer[Node](net)(leaderElectionApp)
    Await.result(Future.sequence(futures), Duration.Inf)
end LeaderElection
