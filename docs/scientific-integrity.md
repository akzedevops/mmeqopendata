# Scientific integrity correction, 14 December 2026

**The former claim that 63% of Myanmar dams screened High or Critical is withdrawn.**
Missing generating capacity incorrectly gave the maximum exposure score. The
source also mixes project statuses and may include aliases. For the corrected
snapshot, **80 to 167 of 254 inventory entries** reach the screening threshold.
Among 160 entries labeled Complete in the source, the corresponding range is
**71 to 142**. Neither range measures failure probability or national prevalence.

This record describes the December correction. The [publication manifest](report/publication.json)
and [diagnostics](report/scientific_checks.json) track subsequent daily builds.
The [November audit](scientific-audit.md) remains a historical record. This is a
computational audit. Independent scientific peer review and facility inspection
remain outstanding.

## Reconstructing the correction

| Check | Baseline 246f2dba6 | Corrected snapshot |
|---|---:|---:|
| Unique catalog IDs | 10,185 | 10,190 |
| High or Critical, all statuses | 160 | 80–167 |
| Annual rate 1/475, mean PGA across sites | 0.143 g | 0.148 g |
| Sites above 0.1 g at that rate | 172 | 176 |
| Illustrative material assignments | 254 earthfill | 25 concrete, 17 rockfill, 5 earthfill |
| Unclassified entries with estimates withheld | 0 | 207 |

The baseline combined CSV Git blob has SHA-256
`855f0779bd1fe3792f36154de3065cf1c3872e0dee88912bcc8757997cf469b1`.
The corrected LF-normalized digest is
`57208a3e23d2724897503c55c4f05893082c8aba61765af0cc9ac2a599ec256c`.
Use the Git snapshot for historical reconstruction. Repeating a live request can yield revisions.

### Earthquake catalog

The [2026 export](https://mmeq.akze.net/api/v2/export?from=2026-01-01&to=2026-12-14&limit=10000&offset=0)
captured at 14:38:39 UTC returned 1,127 records. At the 13 December 14:17:23 UTC
comparison cutoff, 1,125 qualified. Of those, 1,120 IDs were already present.
The five additional rows occurred on 30 September, 31 October and 30 November.
They passed normal validation and geocoding. No existing ID or event within
both 35 seconds and 250 km matched any addition. These are reconciliation
criteria. Physical uniqueness remains uncertain. Nine same-ID changes had newer
upstream timestamps. A 2025 discrepancy with an older remote timestamp was
left unchanged. The [change manifest](https://github.com/akzedevops/mmeqopendata/blob/master/specs/014-catalog-manifest.csv)
records original and replacement fields. One further correction affects only
the May monthly JSON. For event `in_d3E2NDZ4YkdCTEs4R3h4QkZkWjJ1Zz09`,
the 18 June revision in the API, monthly CSV and both annual and combined
stores supersedes the 27 May revision. This leaves aggregate counts unchanged.

A sliding 24-hour eligibility cutoff can divide a calendar day. The former
cursor advanced beyond the month after its first final-day record. Both
exporters now revisit the preceding cutoff month and step by calendar month.
Older revisions still require periodic reconciliation. No historical
USGS backfill was removed. The [strict JSON download](report/catalog.json)
preserves all 32 named columns, uses null for empty cells, numeric coordinates,
depth, magnitude and place distance, and text for other fields. Legacy JSON
may contain bare NaN. Older monthly and yearly headers can omit two ShakeMap
fields. Read columns by name.

For this snapshot, all 625 monthly stores reloaded successfully. The standard
publication build compares 683 CSV and JSON pairs across the monthly, annual
and combined archives. It checks ID, origin time, latitude, longitude, depth
and magnitude, then checks the union at each time scale. A mismatch stops
publication. These checks cannot detect an event absent from every store.
The 2026 Python and Go exports agreed on content across 28 files in an
isolated replay. Windows line endings and some numeric text representations
such as `0` and `0.0` differed. The comparison used a tolerance of 1e-9.

### Inventory, missing data and materials

The [2018 Open Development Mekong inventory](https://data.opendevelopmentmekong.net/en/dataset/myanmar-dams)
combines two sources with acknowledged gaps. It lists 160 complete, 51 proposed,
18 identified, 14 planned, nine under construction, one suspended and one
cancelled entry. These labels describe the source snapshot. The [MIMU/CDE
hydropower layer](https://geonode.themimu.info/layers/geonode:mm_hydropowerdam_pt_v20250812)
offers a newer location check. Of 34 features, 32 were within 1 km of at least
one inventory point. Multiple nearby candidates and different coordinate
roles prevent automatic matching. No source coordinates or statuses were
silently replaced. Coordinates also determine site velocity sampling.

A numerical NaN passed through the old missing-value check. Python's
`min(10, NaN)` returned 10 for all 167 missing MW entries. Replaying the
legacy calculation reproduced all 254 grades. All 117 irrigation entries
lack both MW and a material label. Across the inventory, 186 entries lack at
least one of three size fields, including 82 missing all three.

Each lower exposure score uses known nonnegative contributions only,
`min(10, (0.3 × height_m + 0.02 × capacity_mw + 0.005 × storage_mcm) / 5)`.
Any unknown input permits the cap of 10 in the upper case. A reported zero
remains known. The score weights are 35% shaking, 30% mapped-fault proximity,
20% epicentral proximity and 15% exposure. Thresholds of 7, 5 and 3 apply
before rounding. The grade totals under lower exposure are 21 Critical,
59 High, 114 Moderate and 60 Low. The [CSV](report/dam_risk_scores.csv)
retains lower endpoints under legacy score names and adds upper endpoints and
missing-field names. Under 100 uniform Dirichlet weight draws with seed 42,
the median fractions meeting the High threshold are 19.3% and 68.7%.
These are deliberately broad stress tests of missingness and weighting.
No probability distribution over missing inputs is assumed. See the
[OECD/JRC composite indicator handbook](https://www.oecd.org/content/dam/oecd/en/publications/reports/2008/08/handbook-on-constructing-composite-indicators-methodology-and-user-guide_g1gh9301/9789264043466-en.pdf#page=23).

Only 55 source entries have material descriptions. The pipeline retains the
original text and recognizes explicit construction codes including CG and RCC
as concrete and CFRD as rockfill for illustrative grouping. Sources include the
[IFC baseline](https://www.ifc.org/content/dam/ifc/doc/mgrt/chapter-2-sea-baseline-assessment-hydropower.pdf)
and [JICA engineering guide](https://openjicareport.jica.go.jp/pdf/12024881_02.pdf#page=118).
Ambiguous designs and missing labels receive null damage and loss fields.
Two rows are explicitly withheld.

- Lower Paung Laung is labeled RCC. The [JICA site report](https://openjicareport.jica.go.jp/pdf/12261814_01.pdf#page=183)
  describes rockfill. [Upper Paung Laung](https://www.moep.gov.mm/en/index.php/ignite/contentView/597) is a separate project.
- Thauk Ye Khat 2 is labeled Earth. A [construction report](https://www.burmalibrary.org/docs11/NLM2011-08-28.pdf#page=8)
  and [hydropower review](https://doi.org/10.1007/s13201-019-0984-y) describe concrete-faced rockfill.

All remaining curves use illustrative assumed coefficients. The project has no
verified facility-specific failure models. A risk assessment would require
failure modes, load response and consequences as described in [Reclamation
and USACE guidance](https://www.usbr.gov/damsafety/risk/BestPractices/Chapters/A9-GovernanceAndGuidance.pdf#page=4).

### Magnitudes and sequences

The catalog mixes local, body-wave and other magnitude scales. Preserve
the 128 untyped zero magnitudes and flag them for source review. The automatic
curvature diagnostic for 2000–09 gives Mc 0.2 after declustering. This value
is unsuitable as evidence of detection capability. The audit reports fixed
thresholds 4.0, 4.5 and 5.0 by epoch, plus 1,000 seeded resamples at each
threshold. Percentiles condition on the rows observed. They exclude uncertainty
in detection, magnitude conversions and temporal dependence. The forward
Gardner–Knopoff window leaves 5,011 rows. A fixed 100 km and 30 day comparison
leaves 3,566. Neither eliminates every dependent event on a long rupture.

A defensible Mw conversion needs paired observations by agency, magnitude
range and epoch, with residuals evaluated on withheld events. A global
[mb or Ms relation](https://doi.org/10.1007/s10950-006-9012-4) cannot be applied
to Thai local magnitudes. For future rate models, estimate observation time
by magnitude and zone following the [variable completeness approach](https://doi.org/10.1785/BSSA0700041337).
The published b-values remain conditional on mixed scales.

The March 2025 event uses the catalog counterpart of [GEOFON gfz2025gbpv](https://geofon.gfz.de/eqinfo/event.php?id=gfz2025gbpv)
and the [USGS us7000pn9s rupture](https://earthquake.usgs.gov/product/shakemap/us7000pn9s/us/1744780600412/download/rupture.json).
The geometry was available before day 30. Selection and geometry are checked
together before the publication build. The retrospective fit uses revised
origins in (mainshock, day 30]. Integrals start at day 30. The next 7, 30 and
90 days are nested comparisons. They cannot be treated as independent trials.

| M≥3 footprint | Training rows | Expected in next 30 days | Observed |
|---|---:|---:|---:|
| Whole catalog | 401 | 116.4 | 120 |
| Within 100 km of rupture projection | 342 | 91.2 | 84 |
| Same corridor excluding first day of fitting | 286 | 96.1 | 84 |

The first-day exclusion puts the fitted time offset at its lower search bound.
The sensitivity file also compares 50 and 200 km and M≥4 and 4.5. Detection
can vary during intense sequences ([USGS forecast methods](https://earthquake.usgs.gov/data/oaf/background.php)).
Distant earthquakes may include [remote triggering](https://doi.org/10.1016/j.eqrea.2025.100413).
These comparisons measure selection sensitivity. They do not demonstrate operational skill.

### Ground motion and probabilistic hazard

The 80 archived OpenQuake cases for vertical strike-slip PGA agree to maximum
relative error below 1e-12. Only three retained station pairs lie within
200 km. The station peaks approximate the target horizontal component.
A numerical match cannot establish regional suitability.

The previous 0.1 magnitude step treated M8 as the lower edge of another bin.
Integration now clips the final bin to M8 and evaluates each interval at its
midpoint. Bin mass equals the difference of G–R survival functions at its
edges. No omitted tail is redistributed. All 254 curves are checked for
monotonicity, finite nonnegative rates, Poisson probabilities, reciprocal
return periods and bracketing of 1/475 per year. The revised range is
0.002–0.573 g. There are 176 sites above 0.1 g and 49 above 0.2 g.
The deterministic scenario PGA calculation is separate.

Of 656 declustered events at or above Mc 4.7, 246 are at least 70 km deep.
Holding b and Mc fixed and removing those events changes Meikhtila's 475-year
PGA from 0.129 to 0.114 g. Setting Vs30 to 760 m/s gives 0.087 g.
Changing log sigma by ±20% gives 0.107–0.158 g. These single-factor
comparisons do not classify sources or assign probabilities to model choices.

[Yang et al. (2023)](https://doi.org/10.1186/s40562-023-00301-x) model
active faults, shallow areas and subduction sources separately. A future
extension needs dated geometries, source-specific recurrence and ground-motion
models, regional site data and allocation of background rates to avoid
counting the same seismicity twice. The current result is catalog-only.
Its direction of bias remains unverified.

## Reproduction

Follow the [publication build](https://github.com/akzedevops/mmeqopendata/blob/master/tools/README.md).
Run `mmeq audit` after generating the report to repeat the diagnostic tables.
Run `mmeq publish` to regenerate them along with the paper inputs and homepage.
Compare the normalized input hashes before comparing numbers. Always retain
the original source version alongside any later correction.
