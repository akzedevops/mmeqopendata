---
spec: 015
title: Bound missing exposure and preserve dam types
status: Done
created: 2026-12-14
---

## Problem and design

NaN capacity saturates the exposure score. Preserve missing raw numeric
fields. Include only known contributions in a lower screening score and allow
up to the existing capped exposure score of 10 for missing data. Report both
bounds, their grades and missingness. These are deterministic sensitivity bounds,
not confidence intervals. Keep the legacy score and grade columns as explicitly
labeled lower endpoints. Use the same rule in weight sensitivity.
Report all inventory rows and separately those marked Complete in the source.
Preserve raw dam_type and use explicit conservative material mappings for
illustrative fragility. Leave ambiguous and unknown types unclassified with
null results. Never infer material from function.

## Acceptance criteria

- [x] Test nonfinite inputs, nulls, placeholders, legitimate zeros, known values, caps and grade boundaries.
- [x] Preserve 254 records, their original status, all 55 nonblank type descriptions and all unknowns.
- [x] Regenerate sensitivity, grades, fragility, figures and prose. Verify both grade bounds and status splits.

## Scope and rollback

Part of the coordinated scientific integrity correction (013–018). Review the
catalog, implementation and derived outputs together on a branch. Roll back
as a unit to preserve the original data and publication relationship.
