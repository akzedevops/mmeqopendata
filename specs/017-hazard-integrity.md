---
spec: 017
title: Check hazard calculations and source assumptions
status: Done
created: 2026-12-14
---

## Problem and design

Reproduce the independent AS08 fixtures and annual probability/rate identities.
Check every site, finite values, monotonicity and interpolation support.
Pin the published 2025 scenario to the catalog entry paired to the 2025 rupture.
Evaluate sensitivity to ground motion and source assumptions. Document
requirements for Myanmar-specific models, including recurrence, tectonic
region, depth, magnitude scales and site terms. Do not invent fault slip rates,
logic-tree weights or regional conversions or double count catalog recurrence.

## Acceptance criteria

- [x] Reject invalid curves and a mismatched scenario with tests.
- [x] Benchmark common assumptions against references. Distinguish implementation, observation and regional validation.
- [x] Reproduce 475-year aggregates and document what needs independent research.

## Scope and rollback

Part of the coordinated scientific integrity correction (013–018). Review the
catalog, implementation and derived outputs together on a branch. Roll back
as a unit to preserve the original data and publication relationship.
