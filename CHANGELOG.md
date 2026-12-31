# Changelog

Versions follow [Semantic Versioning](https://semver.org). Before 1.0, a new minor version
(0.x) may change the interface and a new patch version (0.x.y) only corrects errors.

## Unreleased

Results of all benchmark sets can change, because `ware_ops_algos` 0.2.1, 0.3.0 and 0.4.0 correct
algorithms.

### Changed

- The new domain model of `ware_ops_algos` is used, see its changelog. Until its next version is released,
  a fixed commit is used.
- The Foodmart results change. The picker walks from the depot directly to every aisle that is connected to it.
  Before, every tour first went to the nearest node behind the depot. The seeds of seed batching are also chosen
  by the distance from the depot itself. The results of the other benchmark sets stay the same.
- The loaders create `Location`, `Stock` and one shared cart. The Foodmart and the Kris loader state the real
  number of aisles, and no value for distances that the files do not contain.
- The routers get the layout and all batches. The result is always one `RoutingSolution`, and the batches of
  `SingleOrderBatching` are numbered.
- The makespan is the time from the start of the first tour to the end of the last one. The setup is part of the
  tour. Before, it was the latest end time.
- The data cards use the new names and list only what the loaders create. The problem classes are `PRP` and `OBRSP`
  instead of `SPRP` and `OBSRP`.
- With `gen_tour`, the routers create the paths of the tours.
- `RankingEvaluator` is now called `PipelineEvaluator`.
- In the summaries, `order_number` is now `order_id` and `picker_id` is now `resource_id`.
- Scattered Ratliff/Rosenthal routing takes the goods of each order from the stock. Before, every
  order saw the full stock. Results change only if several orders need the same article.
- The loaders raise an error if an instance file is incomplete. Before, `2l-20-45-0` of
  `HennWaescherUniform` was loaded without orders. `prepare_henn_waescher.py` completes it from
  the original archive or leaves it out.

### Fixed

- Tours of scattered Ratliff/Rosenthal routing have the order date and the due date of their order.
  Before, they could not be scheduled.
- The Hessler and Irnich loader sets enough stock for all orders if every article has one location.
  Instances such as Muter and Öncan state a stock of 1, although orders need more.
- The loader of the Kris instances moved the intersections of an aisle without products onto
  another aisle. 166 of the 243 small instances had wrong distances. The large instances are
  not affected.
