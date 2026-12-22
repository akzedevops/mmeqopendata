import os
import json
import logging
import math
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
from matplotlib.patches import Patch
from matplotlib.lines import Line2D
from matplotlib.colors import Normalize
from matplotlib.cm import ScalarMappable

plt.rcParams.update({
    "font.family": "serif",
    "font.size": 11,
    "axes.labelsize": 12,
    "axes.titlesize": 13,
    "legend.fontsize": 9,
    "figure.dpi": 300,
    "savefig.dpi": 300,
    "savefig.bbox": "tight",
    "savefig.pad_inches": 0.1,
})

OUT = "paper/figures"
os.makedirs(OUT, exist_ok=True)

df = pd.read_csv("quake_exports/csv/combined/earthquakes_combined.csv", on_bad_lines="skip")
df["time_utc"] = pd.to_datetime(df["time_utc"], errors="coerce")
df = df.dropna(subset=["time_utc", "mag", "latitude", "longitude", "depth"])

risk = pd.read_csv("report/dam_risk_scores.csv")

with open("myanmar_dams.geojson") as f:
    dams_geo = json.load(f)
dams_df = pd.DataFrame([
    {"name": feat["properties"]["name"], "lat": feat["geometry"]["coordinates"][1],
     "lon": feat["geometry"]["coordinates"][0],
     "status": feat["properties"]["status"], "function": feat["properties"]["function"],
     "capacity_mw": feat["properties"].get("capacity_mw", "")}
    for feat in dams_geo["features"]
])

faults_clipped = None
if os.path.exists("fault_lines.json"):
    import geopandas as gpd
    faults = gpd.read_file("fault_lines.json")
    faults_clipped = faults.cx[92:102, 9:29]

# Myanmar country border for map backgrounds
myanmar_border = None
_border_path = os.path.join("data", "admin", "mmr_admin1.geojson")
if os.path.exists(_border_path):
    import geopandas as gpd
    myanmar_border = gpd.read_file(_border_path)


def _add_border(ax):
    """Add Myanmar state borders as light grey background to a map axis."""
    if myanmar_border is not None:
        myanmar_border.boundary.plot(ax=ax, color="#bbb", linewidth=0.5, zorder=0)
        myanmar_border.plot(ax=ax, color="#f0f0f0", edgecolor="#bbb", linewidth=0.5, alpha=0.4, zorder=0)

# ========== Figure 1: Study area map ==========
fig, ax = plt.subplots(figsize=(10, 12))

_add_border(ax)
ax.scatter(df["longitude"], df["latitude"], s=df["mag"].clip(1)**1.8 * 2,
           c=df["depth"], cmap="RdYlBu_r", alpha=0.4, edgecolors="none",
           norm=Normalize(vmin=0, vmax=150), zorder=2)

dam_colors = {"Complete": "#2196F3", "Proposed": "#90CAF9", "Under Construction": "#FF9800",
              "Planned": "#90CAF9", "Identified Sites": "#90CAF9"}
for _, d in dams_df.iterrows():
    c = dam_colors.get(d["status"], "#888")
    ax.scatter(d["lon"], d["lat"], s=20, c=c, marker="^", edgecolors="k",
               linewidths=0.3, zorder=3)

m77 = df[df["mag"] >= 7.5]
for _, eq in m77.iterrows():
    ax.plot(eq["longitude"], eq["latitude"], "*", color="red", markersize=18,
            markeredgecolor="k", markeredgewidth=0.8, zorder=5)
    ax.annotate(f"M{eq['mag']:.1f}\n{eq['time_utc'].strftime('%Y')}",
                (eq["longitude"], eq["latitude"]),
                textcoords="offset points", xytext=(8, 5), fontsize=8, fontweight="bold")

if faults_clipped is not None:
    faults_clipped.plot(ax=ax, color="purple", linewidth=1.5, alpha=0.6, zorder=1)

ax.set_xlim(92, 102)
ax.set_ylim(9, 29)
ax.set_xlabel("Longitude (\u00b0E)")
ax.set_ylabel("Latitude (\u00b0N)")
ax.set_title("Myanmar Seismicity and Dam Infrastructure")

handles = [
    Line2D([0], [0], marker="o", color="w", markerfacecolor="#d62728", markersize=8, label="Shallow (<30 km)"),
    Line2D([0], [0], marker="o", color="w", markerfacecolor="#ff7f0e", markersize=8, label="Intermediate (30\u201370 km)"),
    Line2D([0], [0], marker="o", color="w", markerfacecolor="#1f77b4", markersize=8, label="Deep (>70 km)"),
    Line2D([0], [0], marker="^", color="w", markerfacecolor="#2196F3", markersize=8, markeredgecolor="k", label="Dam (Complete)"),
    Line2D([0], [0], marker="^", color="w", markerfacecolor="#90CAF9", markersize=8, markeredgecolor="k", label="Dam (Proposed/Planned)"),
    Line2D([0], [0], marker="*", color="w", markerfacecolor="red", markersize=14, markeredgecolor="k", label="M \u2265 7.5"),
    Line2D([0], [0], color="purple", linewidth=2, label="Fault Lines"),
]
ax.legend(handles=handles, loc="lower left", framealpha=0.95, edgecolor="k")
ax.set_aspect(1.0)
fig.savefig(f"{OUT}/fig1_study_area.pdf")
fig.savefig(f"{OUT}/fig1_study_area.png")
plt.close()
print("Figure 1: Study area map")

# ========== Figure 2: Frequency-Magnitude Distribution (CORRECTED) ==========
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 6))

mags = df["mag"].values
mag_bins = np.arange(max(0, mags.min()), mags.max() + 0.1, 0.1)
counts, edges = np.histogram(mags, bins=mag_bins)
centers = (edges[:-1] + edges[1:]) / 2
cumulative_counts = np.cumsum(counts[::-1])[::-1]

# Panel (a): Full FMD with corrected b-value at Mc=4.0
ax1.bar(centers, counts, width=0.1, color="steelblue", edgecolor="none", alpha=0.7, label="Non-cumulative")
ax1_2 = ax1.twinx()
mask_cum = cumulative_counts > 0
ax1_2.plot(centers[mask_cum], cumulative_counts[mask_cum], "k.", markersize=2, alpha=0.5)

mc_corrected = 4.0
# Draw the G-R line from the SAME Aki (1965) MLE b-value the paper text quotes.
# The previous least-squares fit on cumulative counts gave b=0.90, contradicting
# the text's b=0.71 at the identical cutoff (2026-07-06 audit, finding M4);
# cumulative counts are strongly correlated, so LS on them is not the estimator.
from mmeq.analysis.seismology import b_value as _aki_b
b_val, _a_cat, _mc = _aki_b(pd.Series(mags), min_mag=mc_corrected)
mask = (centers >= mc_corrected) & (counts > 0)
if mask.sum() > 2:
    # anchor the line to the observed cumulative count at Mc
    n_at_mc = float(cumulative_counts[np.argmax(centers >= mc_corrected)])
    a_val = np.log10(max(n_at_mc, 1)) + b_val * mc_corrected
    x_fit = np.linspace(mc_corrected, mags.max(), 100)
    y_fit = 10 ** (a_val - b_val * x_fit)
    ax1_2.plot(x_fit, y_fit, "r-", linewidth=2,
               label=f"GR fit (Aki MLE, b={b_val:.2f})")
    ax1_2.set_yscale("log")
    ax1_2.set_ylabel("Cumulative frequency (N)", color="red")

ax1.axvline(mc_corrected, color="gray", linestyle="--", linewidth=1.5, label=f"$M_c$ = {mc_corrected}")
ax1.set_xlabel("Magnitude")
ax1.set_ylabel("Non-cumulative count")
ax1.set_title("(a) Frequency-Magnitude Distribution")
ax1.set_yscale("log")
ax1.set_xlim(0, 8)
lines1, labels1 = ax1.get_legend_handles_labels()
lines2, labels2 = ax1_2.get_legend_handles_labels()
ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper right", fontsize=8)
ax1_2.set_ylim(bottom=0.5)

# Panel (b): b-value stability analysis
mc_tests = np.arange(2.0, 6.1, 0.5)
b_values = []
mc_labels = []
for mc_t in mc_tests:
    m_above = mags[mags >= mc_t]
    if len(m_above) < 20:
        continue
    mean_m = m_above.mean()
    b = np.log10(np.e) / (mean_m - (mc_t - 0.05))
    b_values.append(b)
    mc_labels.append(mc_t)

ax2.plot(mc_labels, b_values, "o-", color="steelblue", linewidth=2, markersize=8)
ax2.axhline(1.0, color="red", linestyle="--", alpha=0.5, label="b = 1.0 (typical)")
ax2.axvline(mc_corrected, color="gray", linestyle="--", alpha=0.7, label=f"$M_c$ = {mc_corrected}")
ax2.set_xlabel("Minimum magnitude ($M_c$)")
ax2.set_ylabel("b-value")
ax2.set_title("(b) b-value Stability Analysis")
ax2.legend()
ax2.set_xlim(1.5, 6.5)
ax2.set_ylim(0, 1.5)
ax2.grid(True, alpha=0.3)

fig.savefig(f"{OUT}/fig2_fmd.pdf")
fig.savefig(f"{OUT}/fig2_fmd.png")
plt.close()
print("Figure 2: FMD (corrected)")

# ========== Figure 3: Depth distribution ==========
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))

ax1.hist(df["depth"], bins=50, color="steelblue", edgecolor="white", alpha=0.8)
ax1.set_xlabel("Depth (km)")
ax1.set_ylabel("Number of events")
ax1.set_title("Depth Distribution")
ax1.axvline(30, color="red", linestyle="--", alpha=0.5, label="30 km")
ax1.axvline(70, color="orange", linestyle="--", alpha=0.5, label="70 km")
ax1.legend()

ax2.scatter(df["depth"], df["mag"], s=3, c="steelblue", alpha=0.3, edgecolors="none")
ax2.set_xlabel("Depth (km)")
ax2.set_ylabel("Magnitude")
ax2.set_title("Magnitude vs Depth")
ax2.axhline(5.0, color="red", linestyle="--", alpha=0.5, label="M5.0")
ax2.axvline(30, color="gray", linestyle="--", alpha=0.3)
ax2.legend()

fig.savefig(f"{OUT}/fig3_depth.pdf")
fig.savefig(f"{OUT}/fig3_depth.png")
plt.close()
print("Figure 3: Depth distribution")

# ========== Figure 4: Dam risk map ==========
fig, ax = plt.subplots(figsize=(10, 12))

_add_border(ax)
grade_colors = {"Critical": "#d62728", "High": "#ff7f0e", "Moderate": "#ffdd57", "Low": "#2ca02c"}
for grade, color in grade_colors.items():
    sub = risk[risk["risk_grade"] == grade]
    if len(sub) == 0:
        continue
    ax.scatter(sub["longitude"], sub["latitude"], s=40, c=color, marker="^",
               edgecolors="k", linewidths=0.3, zorder=3, label=f"{grade} ({len(sub)})")

ax.scatter(df["longitude"], df["latitude"], s=df["mag"].clip(1)**1.5, c="lightgray",
           alpha=0.2, edgecolors="none", zorder=1)

if faults_clipped is not None:
    faults_clipped.plot(ax=ax, color="purple", linewidth=1.5, alpha=0.5, zorder=2)

ax.set_xlim(92, 102)
ax.set_ylim(9, 29)
ax.set_xlabel("Longitude (\u00b0E)")
ax.set_ylabel("Latitude (\u00b0N)")
ax.set_title("Myanmar inventory screening at lower exposure")
ax.legend(loc="lower left", framealpha=0.95, title="Lower grade", edgecolor="k")
ax.set_aspect(1.0)
fig.savefig(f"{OUT}/fig4_dam_risk_map.pdf")
fig.savefig(f"{OUT}/fig4_dam_risk_map.png")
plt.close()
print("Figure 4: Dam risk map")

# ========== Figure 5: PGA attenuation curves (ASK08) ==========
fig, ax = plt.subplots(figsize=(8, 6))

# Use the canonical, validated GMPE from the package rather than a local copy.
# (The previous inline pga_ask08 was the pre-v2 broken model: a1=-0.526, missing
# the site/geometry terms — it disagreed with the pipeline that produces the
# dam PGA scatter on this same figure.)
from mmeq.analysis.dam_risk import estimate_pga_ask08 as pga_ask08

dists = np.logspace(0, 2.8, 200)
for mag, ls in [(7.7, "-"), (7.0, "--"), (6.5, "-."), (6.0, ":")]:
    pgas = [pga_ask08(mag, d, vs30=760) for d in dists]
    ax.loglog(dists, pgas, ls, linewidth=2, label=f"M{mag:.1f}")

# Plot dam PGA vs distance to fault
pga_dams = risk["pga_g"].values
dist_dams = risk["dist_to_rupture_km"].values
mask_valid = ~np.isnan(dist_dams)
ax.scatter(dist_dams[mask_valid], pga_dams[mask_valid], s=15, c="gray", alpha=0.5,
           edgecolors="none", label=f"Dams (N={mask_valid.sum()})")

# Observed PGA at the six USGS ShakeMap stations (same module that produces
# Table tab:validation in the paper) — keeps the figure honest and reproducible.
from mmeq.analysis.shakemap_validation import validate_against_shakemap
_val = validate_against_shakemap(mag=7.7)
_stations = _val[_val["station_code"] != "DAM"]
ax.scatter(_stations["rrup_km"], _stations["pga_observed_g"], s=55, c="blue",
           marker="o", edgecolors="k", zorder=6,
           label=f"ShakeMap stations (N={len(_stations)})")

ax.set_xlabel("Rupture Distance, $R_{rup}$ (km)")
ax.set_ylabel("Peak Ground Acceleration (g)")
ax.set_title("Ground Motion Attenuation (Abrahamson & Silva, 2008)")
ax.legend(loc="upper right", fontsize=8)
ax.set_xlim(0.5, 600)
ax.set_ylim(1e-4, 2)
ax.grid(True, which="both", alpha=0.3)
fig.savefig(f"{OUT}/fig5_pga_attenuation.pdf")
fig.savefig(f"{OUT}/fig5_pga_attenuation.png")
plt.close()
print("Figure 5: PGA attenuation (ASK08)")

# ========== Figure 6: Temporal evolution ==========
fig, ax = plt.subplots(figsize=(12, 5))

df_yr = df.set_index("time_utc").resample("YE").agg(
    count=("mag", "size"),
    max_mag=("mag", "max"),
    mean_mag=("mag", "mean"),
)
ax.bar(df_yr.index.year, df_yr["count"], color="steelblue", alpha=0.7, label="Annual count")

ax2 = ax.twinx()
ax2.plot(df_yr.index.year, df_yr["max_mag"], "r-o", markersize=3, linewidth=1, label="Max magnitude")
ax2.set_ylabel("Maximum Magnitude", color="red")
ax2.set_ylim(0, 9)
ax2.tick_params(axis="y", labelcolor="red")

ax.set_xlabel("Year")
ax.set_ylabel("Number of Events")
ax.set_title(f"Temporal Evolution of Myanmar Seismicity ({df.time_utc.dt.year.min()}\u2013{df.time_utc.dt.year.max()})")
lines1, labels1 = ax.get_legend_handles_labels()
lines2, labels2 = ax2.get_legend_handles_labels()
ax.legend(lines1 + lines2, labels1 + labels2, loc="upper left")
fig.savefig(f"{OUT}/fig6_temporal.pdf")
fig.savefig(f"{OUT}/fig6_temporal.png")
plt.close()
print("Figure 6: Temporal evolution")

# ========== Figure 7: Risk score distribution + sensitivity ==========
fig, axes = plt.subplots(1, 3, figsize=(16, 5))

sens = pd.read_csv("report/sensitivity_analysis.csv")
grade_names = list(grade_colors)
x = np.arange(len(grade_names))
for i, (suffix, label, color) in enumerate([("", "Lower", "#166080"), ("_upper", "Upper", "#c66c20")]):
    axes[0].hist(risk["composite_risk" + suffix], bins=np.linspace(0, 10, 21), histtype="step",
                 color=color, lw=2, label=label)
    counts = risk["risk_grade" + suffix].value_counts().reindex(grade_names, fill_value=0)
    bars = axes[1].bar(x + (i - 0.5) * 0.38, counts, width=0.38, color=color, label=label)
    axes[1].bar_label(bars, padding=3)
    axes[2].plot(np.arange(len(sens)) + 1, sens["critical" + suffix] + sens["high" + suffix],
                 marker=".", ls="none", color=color, label=label, alpha=0.7)
axes[0].set_xlabel("Screening score")
axes[1].set_xticks(x, grade_names)
axes[1].margins(y=0.18)
axes[2].set_xlabel("Weight draw")
for ax, title in zip(axes, ["(a) Score distribution", "(b) Grade counts", "(c) Critical or High by weight draw"]):
    ax.set_ylabel("Inventory entries")
    ax.set_title(title)
    ax.legend(title="Exposure")
fig.tight_layout()

fig.savefig(f"{OUT}/fig7_risk_distribution.pdf")
fig.savefig(f"{OUT}/fig7_risk_distribution.png")
plt.close()
print("Figure 7: Risk distribution + sensitivity")

# ========== Figure 8: Dam status and function ==========
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5))

status_counts = dams_df["status"].value_counts()
ax1.barh(status_counts.index, status_counts.values, color=["#2196F3","#90CAF9","#FF9800","#B0BEC5","#B0BEC5","#EF5350","#B0BEC5"])
ax1.set_xlabel("Number of Dams")
ax1.set_title("Dam Status")
for i, v in enumerate(status_counts.values):
    ax1.text(v + 1, i, str(v), va="center")

func_counts = dams_df["function"].value_counts()
ax2.barh(func_counts.index, func_counts.values, color=["#4CAF50","#2196F3","#FF9800","#9C27B0","#B0BEC5"])
ax2.set_xlabel("Number of Dams")
ax2.set_title("Dam Function")
for i, v in enumerate(func_counts.values):
    ax2.text(v + 1, i, str(v), va="center")

fig.tight_layout(w_pad=4)
fig.savefig(f"{OUT}/fig8_dam_types.pdf", dpi=300, bbox_inches="tight")
fig.savefig(f"{OUT}/fig8_dam_types.png", dpi=300, bbox_inches="tight")
plt.close()
print("Figure 8: Dam types")

# ========== Figure 9: Vs30 map ==========
fig, ax = plt.subplots(figsize=(10, 12))

_add_border(ax)
vs30_data = pd.read_csv("report/dam_vs30.csv")

# Group dams into NEHRP site classes. (Vs30 from the ShakeMap grid is effectively
# continuous, so colouring by raw value would create one legend entry per dam.)
NEHRP_CLASSES = [
    ("E", "< 180", 0, 180, "#d62728"),
    ("D", "180-360", 180, 360, "#ff7f0e"),
    ("C", "360-760", 360, 760, "#2ca02c"),
    ("B", "760-1500", 760, 1500, "#1f77b4"),
    ("A", "> 1500", 1500, 1e9, "#08306b"),
]
for cls, rng, lo, hi, color in NEHRP_CLASSES:
    sub = vs30_data[(vs30_data["vs30"] >= lo) & (vs30_data["vs30"] < hi)]
    if sub.empty:
        continue
    ax.scatter(sub["lon"], sub["lat"], s=30, c=color, marker="^",
               edgecolors="k", linewidths=0.3, zorder=3,
               label=f"NEHRP {cls} ({rng} m/s, {len(sub)})")

if faults_clipped is not None:
    faults_clipped.plot(ax=ax, color="purple", linewidth=1.5, alpha=0.5, zorder=2)

ax.set_xlim(92, 102)
ax.set_ylim(9, 29)
ax.set_xlabel("Longitude (\u00b0E)")
ax.set_ylabel("Latitude (\u00b0N)")
ax.set_title("Site-Specific Vs30 at Dam Sites (Wald & Allen, 2007)")
ax.legend(loc="lower left", framealpha=0.95, title="Vs30 (m/s)", edgecolor="k", fontsize=8)
ax.set_aspect(1.0)
fig.savefig(f"{OUT}/fig9_vs30_map.pdf")
fig.savefig(f"{OUT}/fig9_vs30_map.png")
plt.close()
print("Figure 9: Vs30 map")

# ========== Figure 10: Hazard curves for representative dams ==========
from mmeq.analysis.dam_risk import compute_hazard_curve
from mmeq.analysis.seismology import b_value as calc_bval, decluster_catalog

# PSHA rates from the declustered catalog (Poisson assumption) so the 2025
# aftershock sequence doesn't bias the b-value and inflate the hazard.
df_dec = decluster_catalog(df)
cat_years = max((df["time_utc"].max() - df["time_utc"].min()).days / 365.25, 1.0)
b_val_fig, a_val_fig, mc_fig = calc_bval(df_dec["mag"])

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.8), sharey=True)

# (a) Baseline depth-stratified catalog-only curves at 6 representative dams.
representative_dams = []
for name in ("Kun Chaung", "Taungnyo", "Dam near 21.77N 95.89E", "Ta Nai Hka",
             "Meikhtila", "Dam near 20.85N 96.03E"):
    row = risk.loc[risk.name == name].iloc[0]
    representative_dams.append((name, row.latitude, row.longitude, row.vs30))

line_styles = ["-", "--", "-.", ":", "-", "--"]
colors_hc = ["#d62728", "#ff7f0e", "#2ca02c", "#1f77b4", "#9467bd", "#8c564b"]

for i, (name, dlat, dlon, vs30) in enumerate(representative_dams):
    hc = compute_hazard_curve(
        site_lat=dlat, site_lon=dlon, vs30=vs30, declustered_df=df_dec,
        b_val=b_val_fig, mc=mc_fig, catalog_years=cat_years,
        pga_levels=np.logspace(-2.5, 0.3, 80),
    )
    valid = hc[hc["return_period_yr"] < 1e5]
    if len(valid) > 2:
        ax1.plot(valid["pga_g"], valid["return_period_yr"], line_styles[i % len(line_styles)],
                 linewidth=2, color=colors_hc[i], label=f"{name} ({dlat:.1f}N, Vs30={vs30:.0f})")

ax1.axhline(475, color="gray", linestyle="--", alpha=0.5, label="475 yr (10% in 50 yr)")
ax1.axhline(2475, color="gray", linestyle=":", alpha=0.5, label="2475 yr (2% in 50 yr)")
ax1.set_xscale("log")
ax1.set_yscale("log")
ax1.set_xlabel("Peak Ground Acceleration (g)")
ax1.set_ylabel("Return Period (years)")
ax1.set_title("(a) Catalog-Only Depth-Stratified PSHA")
ax1.legend(loc="lower right", fontsize=7.5)
ax1.set_xlim(0.01, 3)
ax1.set_ylim(1, 1e4)
ax1.grid(True, which="both", alpha=0.3)

# (b) Near-Sagaing active-fault sensitivity (18 mm/yr GAF_127 + 15 km carved background).
from mmeq.analysis.dam_risk import vectorized_distance_to_segments
from mmeq.analysis.gem_faults import load_sagaing_fault_trace

sag_trace = load_sagaing_fault_trace(step_km=5.0)
sens_names = ["Thettaw", "Paung Laung (lower)", "Meikhtila", "Ta Nai Hka"]
sens_colors = ["#d62728", "#ff7f0e", "#2ca02c", "#1f77b4"]
sens_pga_grid = np.logspace(-2.5, 0.5, 80)
for name, col in zip(sens_names, sens_colors):
    row = risk.loc[risk.name == name].iloc[0]
    d_sag = float(vectorized_distance_to_segments(row.latitude, row.longitude, sag_trace["segment_array"]).min())
    hc_cat = compute_hazard_curve(
        site_lat=row.latitude, site_lon=row.longitude, vs30=row.vs30, declustered_df=df_dec,
        b_val=b_val_fig, mc=mc_fig, catalog_years=cat_years,
        pga_levels=sens_pga_grid, include_fault_sources=False,
    )
    hc_hyb = compute_hazard_curve(
        site_lat=row.latitude, site_lon=row.longitude, vs30=row.vs30, declustered_df=df_dec,
        b_val=b_val_fig, mc=mc_fig, catalog_years=cat_years,
        pga_levels=sens_pga_grid, include_fault_sources=True,
    )
    v_cat = hc_cat[hc_cat["return_period_yr"] < 1e5]
    v_hyb = hc_hyb[hc_hyb["return_period_yr"] < 1e5]
    ax2.plot(v_cat["pga_g"], v_cat["return_period_yr"], "-", linewidth=1.8, color=col, alpha=0.85,
             label=f"{name} ({d_sag:.1f} km) — catalog")
    ax2.plot(v_hyb["pga_g"], v_hyb["return_period_yr"], "--", linewidth=2.0, color=col,
             label=f"{name} — hybrid 18 mm/yr")

ax2.axhline(475, color="gray", linestyle="--", alpha=0.5)
ax2.axhline(2475, color="gray", linestyle=":", alpha=0.5)
ax2.set_xscale("log")
ax2.set_yscale("log")
ax2.set_xlabel("Peak Ground Acceleration (g)")
ax2.set_title("(b) Sagaing Fault (18 mm/yr) vs Catalog-Only")
ax2.legend(loc="lower right", fontsize=7.0)
ax2.set_xlim(0.01, 3.2)
ax2.set_ylim(1, 1e4)
ax2.grid(True, which="both", alpha=0.3)

fig.tight_layout(w_pad=2.0)
fig.savefig(f"{OUT}/fig10_hazard_curves.pdf")
fig.savefig(f"{OUT}/fig10_hazard_curves.png")
plt.close()
print("Figure 10: Hazard curves (2-panel catalog vs hybrid Sagaing)")

# ========== Figure 11: Coulomb stress transfer map ==========
from mmeq.analysis.coulomb import compute_coulomb_grid, compute_coulomb_at_dams
from mmeq.analysis.finite_fault import load_fsp_subfaults

logging.basicConfig(level=logging.INFO)

fig, ax = plt.subplots(figsize=(10, 12))

_add_border(ax)
grid_lats, grid_lons, dcfs_grid = compute_coulomb_grid(
    lat_min=17.0, lat_max=27.0, lon_min=93.5, lon_max=100.0, resolution=0.3
)

vmax = 2.0
im = ax.pcolormesh(
    grid_lons, grid_lats, dcfs_grid,
    cmap="RdBu_r", vmin=-vmax, vmax=vmax, shading="auto", alpha=0.7, zorder=1
)
cb = plt.colorbar(im, ax=ax, label="ΔCFS (MPa)", shrink=0.6, pad=0.02)
cb.ax.tick_params(labelsize=9)

coulomb_dams = compute_coulomb_at_dams()
for stress_result in coulomb_dams:
    dam_color = {"Triggered": "#d62728", "Shadow": "#1f77b4", "Neutral": "#888888"}[stress_result["stress_regime"]]
    marker_size = min(80, max(15, abs(stress_result["dcfs_mpa"]) * 20))
    ax.scatter(stress_result["longitude"], stress_result["latitude"], s=marker_size, c=dam_color, marker="^",
               edgecolors="k", linewidths=0.3, zorder=3)

fsp_patches = load_fsp_subfaults()
segs_by_id = {}
for p in fsp_patches:
    segs_by_id.setdefault(p["segment"], []).append(p)
for seg_patches in segs_by_id.values():
    top_c = min(p["center_depth_km"] for p in seg_patches)
    top_row = sorted((p for p in seg_patches if abs(p["center_depth_km"] - top_c) < 0.1),
                     key=lambda p: p["center_lat"])
    lons = [p["center_lon"] for p in top_row]
    lats = [p["center_lat"] for p in top_row]
    ax.plot(lons, lats, "k-", linewidth=3, zorder=4)
    ax.plot(lons, lats, "yellow", linewidth=1.5, zorder=5)

ax.plot(95.925, 22.001, "*", color="red", markersize=20, markeredgecolor="k",
        markeredgewidth=1, zorder=6)
ax.annotate("Mw 7.7\nEpicenter", (95.925, 22.001), textcoords="offset points",
            xytext=(10, 5), fontsize=9, fontweight="bold", color="red")

if faults_clipped is not None:
    faults_clipped.plot(ax=ax, color="gray", linewidth=0.8, alpha=0.4, zorder=0)

triggered = sum(1 for r in coulomb_dams if r["stress_regime"] == "Triggered")
shadow = sum(1 for r in coulomb_dams if r["stress_regime"] == "Shadow")
neutral = sum(1 for r in coulomb_dams if r["stress_regime"] == "Neutral")

legend_elements = [
    Line2D([0], [0], marker="^", color="w", markerfacecolor="#d62728", markersize=8, label=f"Triggered ({triggered})"),
    Line2D([0], [0], marker="^", color="w", markerfacecolor="#1f77b4", markersize=8, label=f"Shadow ({shadow})"),
    Line2D([0], [0], marker="^", color="w", markerfacecolor="#888888", markersize=8, label=f"Neutral ({neutral})"),
    Line2D([0], [0], color="yellow", linewidth=2, label="USGS FFM rupture (530 patches)"),
    Line2D([0], [0], marker="*", color="w", markerfacecolor="red", markersize=14, label="Epicenter"),
]
ax.legend(handles=legend_elements, loc="lower left", fontsize=9)

ax.set_xlim(93.5, 100)
ax.set_ylim(17, 27)
ax.set_xlabel("Longitude (°E)")
ax.set_ylabel("Latitude (°N)")
ax.set_title("3D Okada Coulomb Stress (z = 7.5 km, 2025 Mw 7.7 FFM)")
ax.set_aspect(1.0 / math.cos(math.radians(22)))
ax.grid(True, alpha=0.2)
fig.savefig(f"{OUT}/fig11_coulomb_stress.pdf")
fig.savefig(f"{OUT}/fig11_coulomb_stress.png")
plt.close()
print("Figure 11: Coulomb stress transfer")

# ========== Figure 12: Dam fragility curves ==========
from mmeq.analysis.fragility import (
    generate_fragility_curves, damage_state_probabilities, DAMAGE_STATE_LABELS
)

fig, axes = plt.subplots(1, 3, figsize=(14, 5.5), sharey=True)

colors_frag = {"P(Slight)": "#4CAF50", "P(Moderate)": "#FF9800", "P(Extensive)": "#F44336", "P(Complete)": "#9C27B0"}

for idx, dam_type in enumerate(["earthfill", "concrete", "rockfill"]):
    ax = axes[idx]
    fc = generate_fragility_curves(dam_type)
    for ds in ["P(Slight)", "P(Moderate)", "P(Extensive)", "P(Complete)"]:
        ax.plot(fc["pga_g"], fc[ds], linewidth=2, label=ds, color=colors_frag[ds])
    ax.set_xlabel("PGA (g)")
    ax.set_title(f"{dam_type.capitalize()} Dams")
    ax.set_xlim(0, 2)
    ax.set_ylim(0, 1)
    ax.grid(True, alpha=0.3)
    if idx == 0:
        ax.set_ylabel("Probability of Exceedance")
    ax.legend(fontsize=8, loc="lower right")

fig.suptitle("Seismic Fragility Curves by Dam Type", fontsize=14)
fig.tight_layout(rect=[0, 0, 1, 0.95], w_pad=3)
fig.savefig(f"{OUT}/fig12_fragility_curves.pdf")
fig.savefig(f"{OUT}/fig12_fragility_curves.png")
plt.close()
print("Figure 12: Fragility curves")

# ========== Figure 13: Monte Carlo PGA uncertainty ==========
from mmeq.analysis.dam_risk import monte_carlo_pga
from mmeq.analysis.seismology import b_value as calc_b2

b_mc, a_mc, mc_mc = calc_b2(df["mag"], min_mag=4.0)

mc_df = monte_carlo_pga(df, n_iterations=1000)

fig, axes = plt.subplots(1, 2, figsize=(14, 6))

ax1 = axes[0]
mc_sorted = mc_df.sort_values("pga_p50_g", ascending=False).reset_index(drop=True)
x_pos = np.arange(min(50, len(mc_sorted)))

ax1.errorbar(
    x_pos,
    mc_sorted["pga_p50_g"].values[:50],
    yerr=[
        mc_sorted["pga_p50_g"].values[:50] - mc_sorted["pga_p05_g"].values[:50],
        mc_sorted["pga_p95_g"].values[:50] - mc_sorted["pga_p50_g"].values[:50],
    ],
    fmt="o", markersize=3, linewidth=0.8, color="#1f77b4", ecolor="#aec7e8",
    label="Median and 5th–95th percentiles", zorder=2
)
ax1.axhline(0.1, color="green", linestyle="--", alpha=0.5, label="0.1g threshold")
ax1.axhline(0.2, color="orange", linestyle="--", alpha=0.5, label="0.2g threshold")
ax1.set_xlabel("Dam Rank (by median PGA)")
ax1.set_ylabel("PGA (g)")
ax1.set_title("Monte Carlo PGA Uncertainty (1000 iterations)")
ax1.legend(fontsize=8)
ax1.grid(True, alpha=0.3)

ax2 = axes[1]
pga_all = mc_df["pga_p50_g"].values
p_gt_01 = mc_df["prob_pga_gt_0.1g"].values
p_gt_02 = mc_df["prob_pga_gt_0.2g"].values

ax2.scatter(pga_all, p_gt_02, s=15, alpha=0.5, c="#d62728", label="P(PGA>0.2g)")
ax2.scatter(pga_all, p_gt_01, s=15, alpha=0.3, c="#2ca02c", label="P(PGA>0.1g)")
ax2.set_xlabel("Median PGA (g)")
ax2.set_ylabel("Exceedance Probability")
ax2.set_title("PGA Exceedance Probabilities")
ax2.legend(fontsize=8)
ax2.grid(True, alpha=0.3)

n_gt02 = (mc_df["prob_pga_gt_0.2g"] > 0.5).sum()
n_gt01 = (mc_df["prob_pga_gt_0.1g"] > 0.5).sum()
ax2.annotate(
    f"{n_gt01} dams P>50% exceed 0.1g\n{n_gt02} dams P>50% exceed 0.2g",
    xy=(0.05, 0.95), xycoords="axes fraction", fontsize=9,
    va="top", ha="left",
    bbox=dict(boxstyle="round,pad=0.3", facecolor="wheat", alpha=0.8)
)

fig.tight_layout()
fig.savefig(f"{OUT}/fig13_monte_carlo_pga.pdf")
fig.savefig(f"{OUT}/fig13_monte_carlo_pga.png")
plt.close()
print("Figure 13: Monte Carlo PGA")

print("\nAll figures saved to", OUT)

# ========== Figure 14: OSM Building Exposure ==========
try:
    from mmeq.analysis.osm_exposure import compute_building_exposure
    from mmeq.analysis.finite_fault import load_rupture_trace

    bldg_df = compute_building_exposure()
    trace = load_rupture_trace()

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 7))

    _add_border(ax1)
    _add_border(ax2)

    mmi_colors = {
        "Severe (VIII)": "#d32f2f", "Very Strong (VII)": "#f57c00",
        "Strong (VI)": "#fbc02d", "Moderate (V)": "#4caf50", "Light (IV-)": "#90a4ae",
    }
    for mmi in ["Light (IV-)", "Moderate (V)", "Strong (VI)", "Very Strong (VII)", "Severe (VIII)"]:
        sub = bldg_df[bldg_df["mmi_label"] == mmi]
        ax1.scatter(sub["lon"], sub["lat"], s=1, c=mmi_colors[mmi], alpha=0.5,
                    label=f"{mmi} ({len(sub):,})")

    trace_lons = [t[0] for t in trace]
    trace_lats = [t[1] for t in trace]
    ax1.plot(trace_lons, trace_lats, "k-", linewidth=1.5, label="2025 Rupture")
    ax1.set_xlim(94, 99); ax1.set_ylim(17, 27.5)
    ax1.set_xlabel("Longitude (°E)"); ax1.set_ylabel("Latitude (°N)")
    ax1.set_title("(a) Building Exposure by Shaking Intensity")
    ax1.legend(loc="lower left", fontsize=7, markerscale=5)

    for cat, marker, color in [("hospital", "P", "#d32f2f"), ("school", "s", "#1565c0")]:
        sub = bldg_df[(bldg_df["category"] == cat) & (bldg_df["pga_g"] > 0.05)]
        ax2.scatter(sub["lon"], sub["lat"], s=sub["pga_g"] * 80, c=color, alpha=0.6,
                    marker=marker, label=f"{cat.title()} ({len(sub):,} > 0.05g)")

    ax2.plot(trace_lons, trace_lats, "k-", linewidth=1.5, label="2025 Rupture")
    ax2.set_xlim(94, 99); ax2.set_ylim(17, 27.5)
    ax2.set_xlabel("Longitude (°E)"); ax2.set_ylabel("Latitude (°N)")
    ax2.set_title("(b) Schools & Hospitals in Shaking Zones")
    ax2.legend(loc="lower left", fontsize=8, markerscale=2)

    fig.suptitle("OSM Critical Infrastructure Exposure — 2025 Mw 7.7 (with site Vs30)", fontsize=13, y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.95], w_pad=3)
    fig.savefig(f"{OUT}/fig14_building_exposure.pdf")
    fig.savefig(f"{OUT}/fig14_building_exposure.png")
    plt.close()
    print("Figure 14: Building exposure")
except Exception as e:
    print(f"Figure 14 skipped: {e}")
