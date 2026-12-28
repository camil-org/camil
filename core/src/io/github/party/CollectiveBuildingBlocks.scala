package io.github.party

import Collective.*

object CollectiveBuildingBlocks:

  def share[V](using vm: VM, c: Collective)(initial: V)(f: Field[vm.DeviceId, V] ->{c, vm} V): V =
    rep(initial): v =>
      val neighborValues = nbr(v)
      f(neighborValues)

  trait DistanceSensor:
    def nbrRange(using c: Collective, vm: VM): Field[vm.DeviceId, Double]

  object DistanceSensor:
    def nbrRange(using c: Collective, vm: VM, sensor: DistanceSensor): Field[vm.DeviceId, Double] = sensor.nbrRange
  
  def G[V](using vm: VM, c: Collective)(source: Boolean, initial: V, acc: V ->{c, vm} V, metric: () => Field[vm.DeviceId, Double]) =
    val m = metric()
    rep((Double.MaxValue, initial)): dv =>
      mux(source)((0.0, initial)):
        val (d, v) = nbr((dv._1, dv._2))
          .combine(m)((tuple, metric) => (tuple._1 + metric, tuple._2))
          .withoutSelf
          .values
          .minByOption(_._1)
          .getOrElse((Double.MaxValue, dv._2))
        (d, acc(v))
    ._2

  def distanceTo(source: Boolean)(using vm: VM, c: Collective, sensor: DistanceSensor) =
    G(
      source, 
      initial = (vm.deviceId, 0.0), 
      acc = (nearest, dist) => (vm.deviceId, dist + sensor.nbrRange(nearest).getOrElse(Double.MaxValue)),
      metric = () => sensor.nbrRange
    )._2

  def broadcast[V](source: Boolean, value: V)(using vm: VM, c: Collective, sensor: DistanceSensor) =
    G(source, initial = value, acc = identity, metric = () => sensor.nbrRange)

  def distanceBetween(source: Boolean, target: Boolean)(using VM, Collective, DistanceSensor) =
    broadcast(source, distanceTo(target))

  def C[D: Ordering, V](using vm: VM, c: Collective)(
    potential: D,
    local: V, 
    combine: (V, V) ->{c, vm} V,
    zero: V
  ): V =
    val neighborsPotential = nbr(potential)
    val neighborsParents = nbr(findParent(neighborsPotential).getOrElse(vm.deviceId))
    rep(local): v =>
      val nValues = nbr(v)
      val childValues = neighborsParents.withoutSelf.collect:
        case (childId, parentId) if parentId == vm.deviceId => nValues(childId).getOrElse(zero)
      .foldLeft(zero)(combine)
      combine(local, childValues)

  def S(grain: Double)(using vm: VM, c: Collective, d: DistanceSensor): Boolean =
    val local = (vm.deviceId, 0.0)
    val (leader, _) = share(local): candidates =>
      candidates
        .combine(d.nbrRange) { case ((id, dist), range) => (id, dist + range) }
        .withoutSelf
        .values
        .filter((_, dist) => dist <= grain)
        .foldLeft(local)(Ordering[(vm.DeviceId, Double)].min)
    leader == vm.deviceId

  private def findParent[DeviceId, D: Ordering](potential: Field[DeviceId, D]): Option[DeviceId] =
    val localPotential = potential.localValue
    potential.withoutSelf
      .minByOption(_._2)
      .filter((_, d) => summon[Ordering[D]].lt(d, localPotential))
      .map(_._1)
