# Changelog

Versions follow [Semantic Versioning](https://semver.org). Before 1.0, a new minor version
(0.x) may change the interface and a new patch version (0.x.y) only corrects errors.

## Unreleased

Results of `KrisSmallDataCorrected` can change.

### Fixed

- The loader of the Kris instances moved the intersections of an aisle without products onto
  another aisle. 166 of the 243 small instances had wrong distances. The large instances are
  not affected.
