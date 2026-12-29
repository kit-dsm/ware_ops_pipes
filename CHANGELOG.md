# Changelog

Versions follow [Semantic Versioning](https://semver.org). Before 1.0, a new minor version
(0.x) may change the interface and a new patch version (0.x.y) only corrects errors.

## Unreleased

Results of all benchmark sets can change, because `ware_ops_algos` 0.2.1, 0.3.0 and 0.4.0 correct
algorithms.

### Changed

- `ware_ops_algos` 0.4.0 is used, see its changelog for 0.2.1, 0.3.0 and 0.4.0.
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
