# Changelog

Versions follow [Semantic Versioning](https://semver.org). Before 1.0, a new minor version
(0.x) may change the interface and a new patch version (0.x.y) only corrects errors.

## Unreleased

Results of `KrisSmallDataCorrected` can change.

### Fixed

- The loader of the Kris instances moved the intersections of an aisle without products onto
  another aisle. 166 of the 243 small instances had wrong distances. The large instances are
  not affected.
- The Hessler and Irnich loader sets enough stock for all orders if every article has one location.
  Instances such as Muter and Öncan state a stock of 1, although orders need more.

### Removed

- The unused folders `batching/legacy`, `order_selection` and `routing_config`, and `routing/pl.py`.
- The superseded evaluation scripts in `experiments/evaluation/legacy` and the reference data in
  `data/reference/legacy`, which no script reads. Version 0.1.0 still contains them.
  `results_Muter.csv` of Heßler and Irnich is kept in `data/reference/raw/hessler_irnich`, because it
  is the reference for the original Muter and Öncan instances.
