---
spec: 013
title: Establish the integrity baseline
status: Done
created: 2026-12-14
---

## Problem and design

Freeze 246f2dba6 before repairing any results. Reproduce grades and inspect missing
inputs, status, fragility, selected scenario, matched event IDs, data revisions,
aftershock selection and station coverage. Record external sources, comparison
criteria and evidence gaps in docs/scientific-integrity.md. Reproduce the legacy
zero substitution as a sensitivity case only. Distinguish model agreement from
validation. No new ground-motion equations.

## Acceptance criteria

- [x] Record the Git catalog digest, 10,185 unique IDs, 254 sites, 167 absent capacities and old 160 upper grades.
- [x] Check 80 AS08 reference cases and every hazard curve independently.
- [x] Retain evidence and dated references for a correction notice.

## Scope and rollback

Part of the coordinated scientific integrity correction (013–018). Review the
catalog, implementation and derived outputs together on a branch. Roll back
as a unit to preserve the original data and publication relationship.
