"""Compare the CASOP VBS with the literature results."""

from pathlib import Path

import numpy as np
import pandas as pd

from data import GAP_TOL
from portfolio import add_structure


EVAL_DIR = Path(__file__).resolve().parent
ROOT = EVAL_DIR.parents[1]
REFERENCE_DIR = ROOT / "data" / "reference"
HI_RAW = REFERENCE_DIR / "raw" / "hessler_irnich"
WG_PROCESSED = REFERENCE_DIR / "processed"
BRIANT_RAW = REFERENCE_DIR / "raw" / "briant_et_al"
TABLES_OUT = EVAL_DIR / "tables"

DF_RESULTS = EVAL_DIR / "df_results.parquet"
SPRP = HI_RAW / "results_SPRP.csv"
SPRP_SS = HI_RAW / "results_SPRP-SS.csv"
BAHCECI = HI_RAW / "results_BahceciOencan.csv"
MUTER_WG_BKS = WG_PROCESSED / "muter_oencan_wg2023.csv"
HENN_IDENTIFIERS = HI_RAW / "results_HennWaescher.csv"
HENN_BKS = WG_PROCESSED / "henn_waescher_wg2023.csv"
FOODMART_BKS = REFERENCE_DIR / "transcribed" / "wahlen_2026_foodmart_table_b15.csv"
KRIS_REPORTED = BRIANT_RAW / "reported_results"
KRIS_SMALL_RESULTS = KRIS_REPORTED / "small_results_allT_tlim1800_pack_MT_F.csv"
KRIS_LARGE_RESULTS = [
    KRIS_REPORTED / "large_100orders_cap15_withStrenghTour.csv",
    KRIS_REPORTED / "large_100orders_cap30_withStrenghTour.csv",
]

EXPECTED_REFERENCE_COUNTS = {
    "SPRP": 2400,
    "SPRP-SS": 14300,
    "BahceciOencan": 1350,
    "HennWaescher": 5759,
    "MuterOencanWG": 270,
    "Foodmart": 42,
}


# The paper uses the Wahlen--Gschwind geometry for Muter--Öncan.
PAPER_ORDER = [
    ("SPRP", "distance"),
    ("SPRP-SS", "distance"),
    ("BahceciOencan", "distance"),
    ("HennWaescher", "distance"),
    ("MuterOencanWG", "distance"),
    ("Foodmart", "distance"),
    ("Kris", "total picking time"),
]

PAPER_LABELS = {
    "SPRP": "SPRP",
    "SPRP-SS": "SPRP-SS",
    "BahceciOencan": r"Bahceci--Öncan",
    "HennWaescher": r"Henn--Wäscher",
    "MuterOencanWG": r"Muter--Öncan (WG geometry)",
    "Foodmart": "Foodmart",
    "Kris": "Kris",
}

ALGO_COLS = [
    "item_assignment_algo",
    "batching_algo",
    "routing_algo",
    "scheduling_algo",
]

REF_COLS = [
    "instance_set", "instance_name", "reference_value", "reference_runtime",
    "reference_is_opt", "reference_type", "reference_source", "reference_policy",
]

CMP_COLS = [
    "instance_set", "instance_name", "objective", "strategy", "casop_value",
    "total_cpu_time", "reference_value", "gap_[%]", "reference_is_opt",
    "reference_type", "reference_source", "reference_policy", "reference_runtime",
]


def read_semicolon_csv(path, skiprows=None):
    return pd.read_csv(path, sep=";", decimal=",", thousands=".", skiprows=skiprows)


def bools(s):
    if pd.api.types.is_bool_dtype(s):
        return s.fillna(False).astype(bool)
    return s.astype(str).str.strip().str.lower().eq("true")


def empty(s):
    text = s.astype(str).str.strip().str.lower()
    return s.isna() | text.isin(["", "none", "nan"])


def suffix_once(s, suffix):
    s = s.astype(str)
    return s.where(s.str.endswith(suffix), s + suffix)


def ref_type(is_opt):
    return np.where(is_opt, "optimum", "reported feasible solution")


def gap_min(value, ref):
    out = (value - ref) / ref * 100.0
    return out.mask(out.abs() < 1e-9, 0.0)


def gap_max(value, ref):
    out = (ref - value) / ref * 100.0
    return out.mask(out.abs() < 1e-9, 0.0)


def strategy(row):
    return "+".join(
        str(row[c]) for c in ALGO_COLS
        if c in row.index and pd.notna(row[c]) and str(row[c]).strip() not in ["", "None", "nan"]
    )


def vbs(df, value_col, maximize=False, secondary=None):
    """One complete winning row per instance; ties use lower CPU time."""
    work = df.copy()
    work[value_col] = pd.to_numeric(work[value_col], errors="coerce")
    work["total_cpu_time"] = pd.to_numeric(work["total_cpu_time"], errors="coerce")
    work = work.dropna(subset=["instance_name", value_col])

    cols = ["instance_name", value_col]
    ascending = [True, not maximize]
    for col, asc in secondary or []:
        cols.append(col)
        ascending.append(asc)
    cols.append("total_cpu_time")
    ascending.append(True)

    return (
        work.sort_values(cols, ascending=ascending, kind="mergesort")
        .drop_duplicates("instance_name", keep="first")
    )


def load_casop():
    df = pd.read_parquet(DF_RESULTS, engine="pyarrow").copy()

    # Henn/Waescher
    m = df["instance_set"].eq("HennWaescherClassBased")
    df.loc[m, "instance_name"] = suffix_once(df.loc[m, "instance_name"], "_cb")
    df.loc[m, "instance_set"] = "HennWaescher"
    m = df["instance_set"].eq("HennWaescherUniform")
    df.loc[m, "instance_name"] = suffix_once(df.loc[m, "instance_name"], "_u")
    df.loc[m, "instance_set"] = "HennWaescher"

    # Foodmart
    m = df["instance_set"].eq("FoodmartData")
    df.loc[m, "instance_name"] = (
        df.loc[m, "instance_name"].astype(str)
        .str.replace(r"^instances_|_MAL$", "", regex=True)
    )
    df.loc[m, "instance_set"] = "Foodmart"

    # Kris
    m = df["instance_set"].eq("KrisSmallDataCorrected")
    df.loc[m, "instance_name"] = suffix_once(df.loc[m, "instance_name"], "_small")
    df.loc[m, "instance_set"] = "Kris"
    m = df["instance_set"].eq("KrisLargeData")
    df.loc[m, "instance_name"] = suffix_once(df.loc[m, "instance_name"], "_large")
    df.loc[m, "instance_set"] = "Kris"

    if "strategy" not in df:
        df["strategy"] = df.apply(strategy, axis=1)

    if "total_cpu_time" not in df:
        stage_cols = [c for c in ["ia_time", "routing_input_time", "total_route_time", "scheduling_time"] if c in df]
        if not stage_cols:
            raise ValueError("df_results has no total_cpu_time or stage timing columns")
        df["total_cpu_time"] = sum(pd.to_numeric(df[c], errors="coerce").fillna(0) for c in stage_cols)

    df["total_distance"] = pd.to_numeric(df["total_distance"], errors="coerce")
    return df


# -----------------------------------------------------------------------------
# Literature BKS/reference loaders
# -----------------------------------------------------------------------------

def sprp_refs():
    x = read_semicolon_csv(SPRP)
    x["instance_name"] = x.apply(
        lambda r: f"unit_F1_m{r['num aisles']}_C{r['num cells']}_a{r['num articles']}_{r['random seed']}",
        axis=1,
    )
    x["reference_value"] = pd.to_numeric(x["GS MIP cost"], errors="coerce")
    x["reference_runtime"] = pd.to_numeric(x["GS MIP time cplex [ms]"], errors="coerce") / 1000
    x["reference_is_opt"] = True
    x["reference_source"] = "Heßler & Irnich (2024)"
    x["reference_policy"] = "exact"
    x["instance_set"] = "SPRP"
    x["reference_type"] = ref_type(x["reference_is_opt"])
    return x[REF_COLS].drop_duplicates("instance_name")


def sprp_ss_refs():
    x = read_semicolon_csv(SPRP_SS)

    # results_SPRP-SS.csv also contains the 2,400 alpha=1 instances that
    # constitute the regular SPRP benchmark.  The actual SPRP-SS benchmark
    # contains only the scattered-storage variants (alpha > 1): 14,300 rows.
    alpha = pd.to_numeric(x["alpha"], errors="coerce")
    x = x[alpha.gt(1)].copy()

    demand = np.where(bools(x["unit demand"]), "unit", "varying")
    x["instance_name"] = [
        f"{d}_F{a}_m{m}_C{c}_a{n}_{seed}"
        for d, a, m, c, n, seed in zip(
            demand, x["alpha"], x["num aisles"], x["num cells"],
            x["num articles"], x["random seed"]
        )
    ]
    x["reference_value"] = pd.to_numeric(x["GS MIP cost"], errors="coerce")
    x["reference_runtime"] = pd.to_numeric(x["GS MIP time cplex [ms]"], errors="coerce") / 1000
    x["reference_is_opt"] = True
    x["reference_source"] = "Heßler & Irnich (2024)"
    x["reference_policy"] = "exact"
    x["instance_set"] = "SPRP-SS"
    x["reference_type"] = ref_type(x["reference_is_opt"])
    return x[REF_COLS].drop_duplicates("instance_name")


def bahceci_refs():
    x = read_semicolon_csv(BAHCECI)
    x = x[x["policy"].astype(str).str.lower().eq("optimal")].copy()
    x["instance_name"] = x["filename"].astype(str).str.replace(r"\.txt$", "", regex=True)
    x["reference_value"] = pd.to_numeric(x["UB"], errors="coerce")
    x["reference_runtime"] = pd.to_numeric(x["time [s]"], errors="coerce")
    x["reference_is_opt"] = bools(x["opt?"])
    x["reference_source"] = "Heßler & Irnich (2022)"
    x["reference_policy"] = "optimal"
    x["instance_set"] = "BahceciOencan"
    x["reference_type"] = ref_type(x["reference_is_opt"])
    return x[REF_COLS].drop_duplicates("instance_name")


def henn_prefix_map():
    """Read the Henn--Wäscher instance names from the Heßler--Irnich file."""
    legacy = read_semicolon_csv(HENN_IDENTIFIERS)
    filename = legacy["filename"].astype(str)

    legacy["source_variant"] = np.select(
        [
            filename.str.contains("Instances_Largest_Gap", regex=False),
            filename.str.contains("Instances_S-Shape", regex=False),
        ],
        ["LargestGap", "Traversal"],
        default=None,
    )

    basename = filename.map(lambda s: s.replace("\\", "/").rsplit("/", 1)[-1])
    legacy["prefix"] = basename.str.extract(r"^(\d+[ls])-", expand=False)
    legacy["num_orders"] = pd.to_numeric(legacy["number of orders"], errors="coerce")
    legacy["capacity"] = pd.to_numeric(legacy["capacity"], errors="coerce")

    keys = ["source_variant", "num_orders", "capacity"]
    mapping = legacy.dropna(subset=keys + ["prefix"])[keys + ["prefix"]].copy()

    # Every variant/order/capacity combination must have exactly one prefix.
    n_prefixes = mapping.groupby(keys)["prefix"].nunique()
    bad = n_prefixes[n_prefixes.ne(1)]
    if not bad.empty:
        raise ValueError(
            "Ambiguous Henn/Waescher prefix mapping:\n"
            + bad.to_string()
        )

    mapping = mapping.drop_duplicates(keys).reset_index(drop=True)
    if len(mapping) != 72:
        raise ValueError(
            f"Expected 72 Henn/Waescher variant/order/capacity prefix mappings, "
            f"got {len(mapping)}"
        )
    return mapping


def henn_refs():
    """Load Wahlen & Gschwind (2023) BKS and map them to CASOP instance IDs."""
    x = pd.read_csv(HENN_BKS)
    x["num_orders"] = pd.to_numeric(x["num_orders"], errors="raise").astype(int)
    x["capacity"] = pd.to_numeric(x["capacity"], errors="raise").astype(int)
    x["inst_num"] = pd.to_numeric(x["inst_num"], errors="raise").astype(int)

    prefix_map = henn_prefix_map()
    x = x.merge(
        prefix_map,
        on=["source_variant", "num_orders", "capacity"],
        how="left",
        validate="many_to_one",
        indicator=True,
    )
    missing_map = x[x["_merge"].ne("both")]
    if not missing_map.empty:
        cols = ["source_variant", "num_orders", "capacity"]
        raise ValueError(
            "Missing Henn/Waescher prefix mappings:\n"
            + missing_map[cols].drop_duplicates().to_string(index=False)
        )
    x = x.drop(columns="_merge")

    suffix = x["storage"].map({"UDD": "_u", "CBD": "_cb"})
    if suffix.isna().any():
        bad = sorted(x.loc[suffix.isna(), "storage"].astype(str).unique())
        raise ValueError(f"Unexpected Henn/Waescher storage classes: {bad}")

    x["instance_name"] = (
        x["prefix"].astype(str) + "-"
        + x["num_orders"].astype(str) + "-"
        + x["capacity"].astype(str) + "-"
        + x["inst_num"].astype(str)
        + suffix
    )

    # The source instance is malformed/empty in CASOP and is intentionally absent.
    x = x[x["instance_name"] != "2l-20-45-0_u"].copy()

    x["reference_value"] = pd.to_numeric(x["bks_value"], errors="coerce")
    x["reference_runtime"] = np.nan
    x["reference_is_opt"] = bools(x["bks_is_opt"])
    x["reference_source"] = "Wahlen & Gschwind (2023)"
    x["reference_policy"] = x["bks_source_policy"]
    x["instance_set"] = "HennWaescher"
    x["reference_type"] = ref_type(x["reference_is_opt"])

    out = x[REF_COLS].drop_duplicates("instance_name")
    if len(out) != 5759:
        raise ValueError(f"Expected 5759 Henn/Waescher references, got {len(out)}")
    if int(out["reference_is_opt"].sum()) != 5457:
        raise ValueError(
            "Expected 5457 proven-optimal Henn/Waescher references, got "
            f"{int(out['reference_is_opt'].sum())}"
        )
    return out


def muter_wg_refs():
    """Wahlen & Gschwind (2023) references for the WG-geometry M&O instances."""
    x = pd.read_csv(MUTER_WG_BKS)

    for c in ["capacity", "num_orders", "inst_num", "optimal_bks"]:
        x[c] = pd.to_numeric(x[c], errors="coerce")
    x = x.dropna(subset=["capacity", "num_orders", "inst_num", "optimal_bks"]).copy()

    # W&G number the ten base instances 1..10; CASOP filenames are 0..9.
    x["instance_name"] = x.apply(
        lambda r: (
            f"{int(r['num_orders'])}_{int(r['capacity'])}_{int(r['inst_num']) - 1}"
        ),
        axis=1,
    )

    # These values are directly comparable only to the derived MuterOencanWG
    # set, whose aisle-entry distances follow W&G.  Do not use them for the
    # original MuterOencan set.
    x["reference_value"] = x["optimal_bks"]
    x["reference_runtime"] = np.nan
    x["reference_is_opt"] = bools(x["optimal_bks_is_opt"])
    x["reference_source"] = "Wahlen & Gschwind (2023)"
    x["reference_policy"] = "optimal"
    x["instance_set"] = "MuterOencanWG"
    x["reference_type"] = ref_type(x["reference_is_opt"])

    out = x[REF_COLS].drop_duplicates("instance_name")
    if len(out) != 270:
        raise ValueError(
            f"Expected 270 Wahlen/Gschwind Muter/Oencan references, got {len(out)}"
        )
    if int(out["reference_is_opt"].sum()) != 234:
        raise ValueError(
            "Expected 234 proven-optimal Wahlen/Gschwind Muter/Oencan "
            f"references, got {int(out['reference_is_opt'].sum())}"
        )
    return out


def foodmart_refs():
    x = pd.read_csv(FOODMART_BKS)
    x["instance_name"] = (
        "d" + x["delta"].astype(int).astype(str)
        + "_ord" + x["orders_n"].astype(int).astype(str)
    )
    x["reference_value"] = pd.to_numeric(x["bks_value"], errors="coerce")
    x["reference_runtime"] = np.nan
    x["reference_is_opt"] = x["status"].astype(str).str.lower().eq("proven optimum")
    x["reference_source"] = "Wahlen (2026)"
    x["reference_policy"] = x["routing_policy"] if "routing_policy" in x else "optimal"
    x["instance_set"] = "Foodmart"
    x["reference_type"] = ref_type(x["reference_is_opt"])
    out = x[REF_COLS].drop_duplicates("instance_name")
    if len(out) != 42 or not out["reference_is_opt"].all():
        raise ValueError("Expected 42 proven-optimal Foodmart references")
    return out


def load_distance_refs():
    refs = pd.concat(
        [sprp_refs(), sprp_ss_refs(), bahceci_refs(), henn_refs(), muter_wg_refs(), foodmart_refs()],
        ignore_index=True,
    )
    if refs.duplicated(["instance_set", "instance_name"]).any():
        raise ValueError("Duplicate literature reference keys")
    for name, expected in EXPECTED_REFERENCE_COUNTS.items():
        actual = int(refs["instance_set"].eq(name).sum())
        if actual != expected:
            raise ValueError(f"{name}: expected {expected} references, got {actual}")
    return refs


# -----------------------------------------------------------------------------
# Briant/Kris references
# -----------------------------------------------------------------------------

def kris_instance_names(df, suffix):
    instance_id = pd.to_numeric(df["InstanceId"], errors="coerce")
    replication = pd.to_numeric(df["Replication"], errors="coerce")
    valid = instance_id.notna() & replication.notna()
    names = pd.Series(index=df.index, dtype="object")
    names.loc[valid] = (
        "instances_"
        + instance_id.loc[valid].astype(int).astype(str)
        + "_"
        + replication.loc[valid].astype(int).astype(str)
        + suffix
    )
    return names


def load_kris_refs():
    small = pd.read_csv(KRIS_SMALL_RESULTS)
    small["instance_name"] = kris_instance_names(small, "_small")
    small["reference_value"] = pd.to_numeric(
        small["OptimalValue"], errors="coerce"
    )
    small = small.dropna(subset=["instance_name", "reference_value"]).copy()
    small["reference_is_opt"] = True
    small["reference_type"] = "optimum"
    small["reference_policy"] = "reported optimum"

    large_frames = []
    for path in KRIS_LARGE_RESULTS:
        frame = pd.read_csv(path)
        frame["instance_name"] = kris_instance_names(frame, "_large")
        upper_bounds = [
            pd.to_numeric(frame[col], errors="coerce")
            for col in ["UBILS", "UBCGH"]
            if col in frame
        ]
        frame["reference_value"] = pd.concat(upper_bounds, axis=1).min(axis=1)
        large_frames.append(frame)

    large = pd.concat(large_frames, ignore_index=True)
    large = large.dropna(subset=["instance_name", "reference_value"]).copy()
    large["reference_is_opt"] = False
    large["reference_type"] = "reported feasible solution"
    large["reference_policy"] = "best reported upper bound"

    for frame in [small, large]:
        frame["instance_set"] = "Kris"
        frame["reference_runtime"] = np.nan
        frame["reference_source"] = "Briant et al. (2023)"

    small = small[REF_COLS]
    large = large[REF_COLS]
    refs = pd.concat([small, large], ignore_index=True)

    duplicates = refs[refs.duplicated(["instance_set", "instance_name"], keep=False)]
    if not duplicates.empty:
        sample = duplicates[["instance_name", "reference_value"]].head(20)
        raise ValueError(
            "Duplicate Kris reference keys:\n" + sample.to_string(index=False)
        )

    return refs


# -----------------------------------------------------------------------------
# Comparisons
# -----------------------------------------------------------------------------

def literature_portfolio_diagnostic(candidates, compared):
    """Compare solution structures on the referenced distance population."""
    work = candidates[candidates["instance_name"].isin(compared["instance_name"])]
    work = add_structure(work)
    row = {"Instance Set": compared["instance_set"].iloc[0],
           "# Instances": compared["instance_name"].nunique(),
           "Full mean gap to BKS [%]": compared["gap_[%]"].mean()}

    work["family"] = np.where(work["structure"].eq("sequential"), "sequential", "integrated")
    best = work.groupby(["instance_name", "family"])["total_distance"].min().unstack()
    if "integrated" not in best:
        return row
    if best.isna().any().any():
        raise ValueError("Integrated/sequential comparison requires both families on every instance")
    full = best.min(axis=1)
    difference = 100.0 * (best["integrated"] - best["sequential"]) / full
    ties = difference.abs().le(GAP_TOL)
    loss = 100.0 * (best["sequential"] - full) / full
    loss = loss.mask(loss.abs().le(GAP_TOL), 0.0)
    reference = compared.set_index("instance_name")["reference_value"]
    row.update({
        "# integrated strictly better": int(difference.lt(-GAP_TOL).sum()),
        "# objective ties": int(ties.sum()),
        "# sequential strictly better": int(difference.gt(GAP_TOL).sum()),
        "Sequential mean loss to VBS [%]": loss.mean(),
        "Sequential mean gap to BKS [%]": gap_min(best["sequential"], reference).mean(),
        "Integrated mean gap to BKS [%]": gap_min(best["integrated"], reference).mean(),
    })
    return row


def integrated_contribution_table(table):
    """Build the paper ablation for the two integrated alternatives."""
    integrated = table.dropna(subset=["# integrated strictly better"]).copy()
    expected = ["SPRP-SS", "BahceciOencan"]
    if integrated["Instance Set"].tolist() != expected:
        raise ValueError(
            "Expected integrated comparisons for " + ", ".join(expected)
        )

    labels = {
        "SPRP-SS": ("SPRP-SS", "RR-NF"),
        "BahceciOencan": (r"BahceciOencan", "CBR"),
    }
    rows = []
    for _, row in integrated.iterrows():
        display, approach = labels[row["Instance Set"]]
        n = row["# Instances"]
        rows.append({
            "Instance Set": display,
            "Integrated": approach,
            "Integrated better [%]": (
                100.0 * row["# integrated strictly better"] / n
            ),
            "Tie [%]": 100.0 * row["# objective ties"] / n,
            "Sequential better [%]": (
                100.0 * row["# sequential strictly better"] / n
            ),
            "Full VBS gap to BKS [%]": row["Full mean gap to BKS [%]"],
            "Sequential-only gap to BKS [%]": (
                row["Sequential mean gap to BKS [%]"]
            ),
            "Integrated-only gap to BKS [%]": (
                row["Integrated mean gap to BKS [%]"]
            ),
        })
    return pd.DataFrame(rows)


def write_integrated_contribution_latex(table, path):
    """Write the canonical LaTeX form of the integrated-approach ablation."""
    lines = [
        r"\begin{table}[tbp]",
        r"\centering",
        r"\caption{Contribution of integrated approaches to the literature-comparison VBS. "
        r"Outcome shares compare the integrated approach with the best sequential "
        r"pipeline per instance; gaps are means of per-instance gaps to the BKS.}",
        r"\label{tab:integrated_contribution}",
        r"\footnotesize",
        r"\setlength{\tabcolsep}{4pt}",
        r"\begin{tabular}{@{}llrrrrrr@{}}",
        r"\toprule",
        r"& & \multicolumn{3}{c}{Outcome [\% instances]} "
        r"& \multicolumn{3}{c}{Mean gap to BKS [\%]} \\",
        r"\cmidrule(lr){3-5}\cmidrule(l){6-8}",
        r"Instance Set & Integrated & Int. better & Tie & Seq. better "
        r"& Full & Seq. only & Int. only \\",
        r"\midrule",
    ]
    for _, row in table.iterrows():
        lines.append(
            rf"\textit{{{row['Instance Set']}}} & {row['Integrated']} "
            + "& "
            + " & ".join(
                f"{row[column]:.1f}"
                for column in [
                    "Integrated better [%]",
                    "Tie [%]",
                    "Sequential better [%]",
                ]
            )
            + f" & {row['Full VBS gap to BKS [%]']:.3f}"
            + f" & {row['Sequential-only gap to BKS [%]']:.3f}"
            + f" & {row['Integrated-only gap to BKS [%]']:.3f} \\\\"
        )
    lines += [r"\bottomrule", r"\end{tabular}", r"\end{table}", ""]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines), encoding="utf-8")


def distance_comparisons(casop, refs):
    out = []
    diagnostics = []
    for name in ["SPRP", "SPRP-SS", "BahceciOencan", "HennWaescher", "MuterOencanWG", "Foodmart"]:
        x = casop[casop["instance_set"].eq(name)].copy()
        x = x[x["total_distance"].notna() & x["total_distance"].gt(0)]
        if "scheduling_algo" in x:
            x = x[empty(x["scheduling_algo"])]
        candidates = x
        x = vbs(x, "total_distance")
        r = refs[refs["instance_set"].eq(name)].copy()

        casop_names = set(x["instance_name"])
        missing = r.loc[~r["instance_name"].isin(casop_names), "instance_name"]
        if len(missing):
            sample = ", ".join(missing.head(10).astype(str))
            raise ValueError(
                f"{name}: {len(missing)} literature references have no CASOP VBS match. "
                f"First missing keys: {sample}"
            )

        x = x.merge(
            r,
            on=["instance_set", "instance_name"], how="inner", validate="one_to_one"
        )
        x["objective"] = "distance"
        x["casop_value"] = x["total_distance"]
        x["gap_[%]"] = gap_min(x["casop_value"], x["reference_value"])
        diagnostics.append(literature_portfolio_diagnostic(candidates, x))
        out.append(x[CMP_COLS])
    diagnostic_table = pd.DataFrame(diagnostics)
    ablation = integrated_contribution_table(diagnostic_table)
    ablation.to_csv(
        TABLES_OUT / "integrated_contribution.csv", index=False
    )
    write_integrated_contribution_latex(
        ablation,
        TABLES_OUT / "integrated_contribution.tex",
    )
    print("\nLiterature portfolio diagnostics\n")
    print(diagnostic_table.to_string(index=False))
    return out


def kris_comparisons(casop, refs):
    """Compare CASOP to Kris on deadline-feasible total picking time."""
    raw = casop[casop["instance_set"].eq("Kris")].copy()
    r = refs[refs["instance_set"].eq("Kris")].copy()

    if "scheduling_algo" in raw:
        raw = raw[~empty(raw["scheduling_algo"])].copy()

    raw["total_time"] = pd.to_numeric(raw["total_time"], errors="coerce")
    raw["max_lateness"] = pd.to_numeric(raw["max_lateness"], errors="coerce")

    missing_total_time = raw["total_time"].isna() | raw["total_time"].le(0)
    missing_lateness = raw["max_lateness"].isna()
    if missing_total_time.any():
        print(
            f"[Kris] WARNING: {int(missing_total_time.sum())} scheduled rows have "
            "missing/non-positive total_time"
        )
    if missing_lateness.any():
        print(
            f"[Kris] WARNING: {int(missing_lateness.sum())} scheduled rows have "
            "missing max_lateness"
        )

    x = raw[~missing_total_time & ~missing_lateness].copy()

    # max_lateness directly represents the hard-deadline constraint.
    feasible_by_lateness = x["max_lateness"].le(1e-6)

    # The two feasibility fields should agree when both are present.
    if "on_time_rate" in x:
        on_time = pd.to_numeric(x["on_time_rate"], errors="coerce")
        comparable = on_time.notna()
        feasible_by_rate = on_time.ge(100.0 - 1e-9)
        mismatch = comparable & feasible_by_lateness.ne(feasible_by_rate)
        if mismatch.any():
            sample = x.loc[mismatch, [
                "instance_name", "strategy", "max_lateness", "on_time_rate", "total_time"
            ]].head(10)
            print(
                f"[Kris] WARNING: {int(mismatch.sum())} rows disagree on deadline "
                "feasibility between max_lateness and on_time_rate; first:\n"
                + sample.to_string(index=False)
            )

    x = x[feasible_by_lateness].copy()

    # Total time is scheduler-independent for a fixed routing/batching solution.
    # Prefer the most robust schedule when total_time ties.
    x = vbs(x, "total_time", secondary=[("max_lateness", True)])

    x = x.merge(
        r,
        on=["instance_set", "instance_name"],
        how="inner",
        validate="one_to_one",
    )
    x["objective"] = "total picking time"
    x["casop_value"] = x["total_time"]
    x["gap_[%]"] = gap_min(x["casop_value"], x["reference_value"])

    contradictions = x[
        x["reference_is_opt"] & x["gap_[%]"].lt(-1e-9)
    ]
    if not contradictions.empty:
        sample = contradictions[
            ["instance_name", "casop_value", "reference_value", "gap_[%]"]
        ].head(10)
        raise ValueError(
            "CASOP is below a Kris reference marked as optimal:\n"
            + sample.to_string(index=False)
        )

    return x[CMP_COLS]



def paper_table(cmp, refs):
    """Build the literature BKS comparison table."""
    rows = []

    for name, objective in PAPER_ORDER:
        r = refs[refs["instance_set"].eq(name)].copy()
        c = cmp[
            cmp["instance_set"].eq(name)
            & cmp["objective"].eq(objective)
        ].copy()

        if r.empty:
            raise ValueError(f"No BKS available for paper row {name}")

        n_bks = r["instance_name"].nunique()
        n_optimal = int(r["reference_is_opt"].sum())
        n_feasible = c["instance_name"].nunique()
        n_vbs_optimal = c.loc[
            (
                c["reference_is_opt"]
                & c["gap_[%]"].abs().le(GAP_TOL)
            ),
            "instance_name",
        ].nunique()

        if n_optimal > n_bks:
            raise ValueError(
                f"{name}: {n_optimal} proven optima for only {n_bks} BKS"
            )
        if n_feasible > n_bks:
            raise ValueError(
                f"{name}: {n_feasible} feasible CASOP instances for only "
                f"{n_bks} BKS"
            )
        if n_vbs_optimal > n_optimal:
            raise ValueError(
                f"{name}: VBS matches {n_vbs_optimal} proven optima, but only "
                f"{n_optimal} proven optima are available"
            )

        mean_gap = (
            c["gap_[%]"].mean()
            if not c.empty
            else np.nan
        )

        rows.append({
            "Instance Set": PAPER_LABELS[name],
            "Objective": "picking time" if name == "Kris" else objective,
            "# BKS": n_bks,
            "# Proven opt.": n_optimal,
            "# VBS = opt.": n_vbs_optimal,
            "# CASOP feasible": n_feasible,
            "Gap to BKS [%]": mean_gap,
        })

    return pd.DataFrame(rows)


def write_paper_latex(table, path):
    lines = [
        r"\begin{table}[tbp]",
        r"\centering",
        r"\caption{Comparison with best-known solutions (BKS) reported in the "
        r"literature. Proven opt.\ denotes BKS for which optimality is proven. "
        r"VBS = opt.\ counts proven-optimal BKS matched by the VBS within the "
        r"evaluation tolerance. "
        r"Gaps are means of per-instance relative gaps over instances with a "
        r"feasible CASOP solution.}",
        r"\label{tab:validation}",
        r"\small",
        r"\setlength{\tabcolsep}{4pt}",
        r"\begin{tabular}{@{}llrrrrr@{}}",
        r"\toprule",
        r"Instance Set & Objective & \# BKS & \# Proven opt. & \# VBS = opt. & "
        r"\# CASOP feasible & Gap to BKS [\%] \\",
        r"\midrule",
    ]

    for _, row in table.iterrows():
        gap = (
            "--"
            if pd.isna(row["Gap to BKS [%]"])
            else f"{float(row['Gap to BKS [%]']):.3f}"
        )

        lines.append(
            rf"\textit{{{row['Instance Set']}}} "
            rf"& {row['Objective']} "
            rf"& {int(row['# BKS']):,} "
            rf"& {int(row['# Proven opt.']):,} "
            rf"& {int(row['# VBS = opt.']):,} "
            rf"& {int(row['# CASOP feasible']):,} "
            rf"& {gap} \\"
        )

    lines += [
        r"\bottomrule",
        r"\end{tabular}",
        r"\end{table}",
        "",
    ]

    path.write_text("\n".join(lines), encoding="utf-8")


def main():
    required = [
        DF_RESULTS, SPRP, SPRP_SS, BAHCECI, MUTER_WG_BKS,
        HENN_IDENTIFIERS, HENN_BKS, FOODMART_BKS,
        KRIS_SMALL_RESULTS, *KRIS_LARGE_RESULTS,
    ]
    missing = [str(p) for p in required if not p.exists()]
    if missing:
        raise FileNotFoundError(
            "Missing required inputs:\n  " + "\n  ".join(missing)
        )

    TABLES_OUT.mkdir(parents=True, exist_ok=True)
    WG_PROCESSED.mkdir(parents=True, exist_ok=True)

    casop = load_casop()
    distance_refs = load_distance_refs()
    kris_reference = load_kris_refs()

    evaluated_kris = set(
        casop.loc[casop["instance_set"].eq("Kris"), "instance_name"]
        .dropna()
        .astype(str)
    )
    kris_reference = kris_reference[
        kris_reference["instance_name"].isin(evaluated_kris)
    ].copy()
    if len(kris_reference) != 295:
        raise ValueError(
            "Expected 295 Kris references in the CASOP-evaluated population, "
            f"got {len(kris_reference)}"
        )
    if int(kris_reference["reference_is_opt"].sum()) != 242:
        raise ValueError(
            "Expected 242 proven-optimal Kris references in the comparable "
            "population."
        )

    refs = pd.concat([distance_refs, kris_reference], ignore_index=True)

    cmp = pd.concat(
        distance_comparisons(casop, distance_refs)
        + [kris_comparisons(casop, kris_reference)],
        ignore_index=True,
    )

    contradictions = cmp[
        cmp["reference_is_opt"]
        & cmp["gap_[%]"].lt(-1e-9)
        & ~cmp["instance_set"].eq("Kris")
    ]
    if not contradictions.empty:
        sample = contradictions[
            ["instance_set", "instance_name", "casop_value",
             "reference_value", "gap_[%]"]
        ].head(20)
        raise ValueError(
            "CASOP is below one or more proven optima. "
            "Check instance mapping/objective units:\n"
            + sample.to_string(index=False)
        )

    paper = paper_table(cmp, refs)

    refs.sort_values(["instance_set", "instance_name"]).to_csv(
        WG_PROCESSED / "reference_values.csv", index=False
    )
    paper.to_csv(TABLES_OUT / "literature_comparison.csv", index=False)
    write_paper_latex(paper, TABLES_OUT / "literature_comparison.tex")

    print("\nPaper table\n")
    print(paper.to_string(index=False))

    print(f"\nPaper table written to {TABLES_OUT}")


if __name__ == "__main__":
    main()
