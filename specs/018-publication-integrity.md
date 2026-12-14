---
spec: 018
title: Synchronize the scientific correction
status: Done
created: 2026-12-14
---

## Problem and design

Publish the audit and generated values with the same catalog, dam inventory
and scenario. Label screening bounds throughout the homepage, README, dashboard,
reports and paper. Remove obsolete claims, generate sensitivity statistics and
record input hashes and scientific configuration. Rebuild figures, tables and PDFs.
No automatic public release during review.

## Acceptance criteria

- [x] Cross-check current numbers, strict JSON, downloadable files and paper compilation.
- [x] Run Ruff, pytest, Go vet/tests and affected stages. Review actual changes independently.
- [x] Record disclosures, reproducibility instructions and any unvalidated assumptions.

## Scope and rollback

Part of the coordinated scientific integrity correction (013–018). Review the
catalog, implementation and derived outputs together on a branch. Roll back
as a unit to preserve the original data and publication relationship.
