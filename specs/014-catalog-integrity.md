---
spec: 014
title: Close partial-month gaps in both exporters
status: Done
created: 2026-12-14
---

## Problem and design

The 24-hour validation cutoff can land partway through a month's final day.
Starting from the next day skips later events, while advancing by month from
a non-first day can skip the final month. Use the earlier of the cursor month
and the month before the cutoff month, respecting the configured start year.
Merge monthly by ID, preserving backfilled rows, and handle failures before
advancing. Compare with the live export and record provenance of corrections.
Keep legacy files readable and all research fields, including the combined
32 columns. Provide a strict JSON download with nulls for absent data alongside
the compatibility format. Avoid rewriting unrelated historical exports.

## Acceptance criteria

- [x] Test partial month ends, leap/year boundaries, skipped runs and repeat runs in Python and Go.
- [x] Validate additions, reject same IDs and candidates within 35 s AND 250 km, preserve historical rows and record revisions.
- [x] Compare monthly, annual and combined IDs and fields, validate strict download and run both test suites.

## Scope and rollback

Part of the coordinated scientific integrity correction (013–018). Review the
catalog, implementation and derived outputs together on a branch. Roll back
as a unit to preserve the original data and publication relationship.
