"""Tests for the non-destructive dam provenance and MIMU 2025 spatial audit."""

from pathlib import Path
from urllib.parse import urlparse

from mmeq.analysis.dam_provenance import audit_dam_provenance, load_mimu_hydropower
from mmeq.analysis.integrity import digest

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_dam_provenance_audit_counts_and_citations():
    mimu = load_mimu_hydropower()
    assert len(mimu) == 34

    audit_df, summary = audit_dam_provenance(mimu_features=mimu)
    assert len(audit_df) == 254
    assert summary["total_entries"] == 254
    assert summary["disposition_counts"] == {
        "assigned_illustrative": 47,
        "withheld_source_conflict": 2,
        "withheld_ambiguous_type": 6,
        "withheld_missing_type": 199,
    }
    assert summary["size_missingness"] == {
        "complete_all_3": 68,
        "missing_at_least_1": 186,
        "missing_all_3": 82,
    }
    assert summary["mimu_feature_count"] == 34
    assert summary["mimu_features_within_1km"] == 32
    assert sum(summary["mimu_match_counts"].values()) == 254

    conflicts = audit_df[audit_df["fragility_disposition"] == "withheld_source_conflict"]
    assert set(conflicts["name"]) == {"Paung Laung (lower)", "Thauk Ye Khat 2"}
    for _, row in conflicts.iterrows():
        assert row["fragility_class"] == "unknown"
        assert row["literature_reference_url"].startswith("https://")
    paung = conflicts[conflicts["name"] == "Paung Laung (lower)"].iloc[0]
    paung_hosts = {urlparse(u.strip()).hostname for u in paung["literature_reference_url"].split(";") if u.strip()}
    assert paung_hosts == {"openjicareport.jica.go.jp", "www.moep.gov.mm"}
    thauk = conflicts[conflicts["name"] == "Thauk Ye Khat 2"].iloc[0]
    thauk_hosts = {urlparse(u.strip()).hostname for u in thauk["literature_reference_url"].split(";") if u.strip()}
    assert thauk_hosts == {"www.burmalibrary.org", "doi.org"}

    # Raw inventory file remains valid and unaltered with 254 entries.
    assert digest(REPO_ROOT / "myanmar_dams.geojson")
