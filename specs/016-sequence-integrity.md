---
spec: 016
title: Audit magnitude completeness and aftershock forecasts
status: Done
created: 2026-12-14
---

## Problem and design

Add diagnostics for magnitude scales, time-dependent completeness, stability
and alternative declustering windows. Preserve original magnitudes. Avoid
unvalidated conversions. Compare the nationwide 30-day Omori fit with
rupture-distance selections, audit early incompleteness and hold out later
events. Integrate expected counts analytically at the requested horizons.
Anchor time to an explicit observation date, and label exploratory results.
Do not present the full regional fit as an operational forecast.

## Acceptance criteria

- [x] Quantify the effect of spatial selection and evaluate held-out counts without future leakage.
- [x] Test integral at p=1, neighboring values and non-grid horizons. Document the observation cutoff.
- [x] Report mixed scales and regional/temporal limitations with references.

## Scope and rollback

Part of the coordinated scientific integrity correction (013–018). Review the
catalog, implementation and derived outputs together on a branch. Roll back
as a unit to preserve the original data and publication relationship.
