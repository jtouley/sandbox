"""Parity and speed: the original Python rules against the Rust port, on the same inputs.

    uv run --no-project --with pydantic --with httpx \
        python bench/parity.py --repo <path to coffee-data-tracker>

Inputs:
- synthetic products generated here (deterministic, seeded), for every kind;
- with --fixtures, the original repo's labelled train and validation inputs, read in place from
  its tests/fixtures
  (never copied here, and never its test sets).

Each kind runs in its own child process (Python worker, then the Rust binary), so wall time and
peak memory (VmHWM, reported by each child) are per process. Outputs, a JSON report and the
inputs go to bench/out/ (gitignored).
"""

from __future__ import annotations

import argparse
import json
import os
import random
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT = HERE / "out"
KINDS = ("classify", "extract", "bag")

# --- synthetic products ---------------------------------------------------------------------------

COUNTRIES = [
    "Ethiopia",
    "Kenya",
    "Colombia",
    "Guatemala",
    "Brazil",
    "Honduras",
    "Peru",
    "Rwanda",
    "Costa Rica",
    "Papua New Guinea",
    "El Salvador",
    "Sumatra",
    "Java",
    "Mexico",
    "Yemen",
    "Burundi",
    "Panama",
]
DEMONYMS = [
    "Kenyan",
    "Ethiopian",
    "Colombian",
    "Guatemalan",
    "Brazilian",
    "Peruvian",
    "Costa Rican",
]
REGIONS = [
    "Huila",
    "Yirgacheffe",
    "Guji",
    "Nyeri",
    "Huehuetenango",
    "Marcala",
    "Santa Barbara",
    "Antigua",
    "Tarrazu",
    "Boquete",
    "Cerrado Mineiro",
    "Narino",
    "Sidama",
]
VARIETALS = [
    "Gesha",
    "SL-28",
    "SL 34",
    "Pink Bourbon",
    "Caturra",
    "Typica",
    "74110",
    "Heirloom",
    "Pacamara",
    "Castillo",
    "Ruiru 11",
    "Wush Wush",
]
PROCESSES = [
    "Washed",
    "Natural",
    "Honey",
    "Anaerobic Natural",
    "Wet-Hulled",
    "Fully Washed",
    "Carbonic",
    "",
]
ROASTS = ["Light Roast", "Medium Roast", "Dark Roast", "French Roast", "Espresso", "Filter", ""]
NAMES = [
    "Morning Light",
    "House",
    "Sunrise",
    "El Paraiso",
    "Finca Santa Barbara",
    "La Esperanza",
    "Lot 7",
    "Mocha Java",
    "Night Owl",
    "Survival Sauce",
    "Gold Miners",
    "Star of the North",
    "Cherry Bomb",
]
NOT_COFFEE = [
    "Hario V60 Dripper",
    "Ceramic Mug",
    "Logo T-Shirt",
    "Gift Card",
    "Coffee Subscription",
    "Earl Grey Tea",
    "Green Coffee Beans - Ethiopia",
    "Gasket (VITE3X10)",
    "Cold Brew Concentrate 32 oz",
    "Paper Filters, 100 ct",
    "Baratza Encore Burr Set",
    "[Test] Product",
    "Wholesale - 5LB House Blend",
    "Pumpkin Latte",
    "Classic Black Cold Brew",
    "Sampler Box",
    "Chocolate Covered Espresso Beans",
    "Case of 6 - 10 oz. bags",
    "BBQ Sauce",
    "Sugar Cookie Decaf",
    "Matcha Powder",
    "Cappuccino Cups",
]
SIZES = [
    "12 oz",
    "1 lb",
    "2 lb",
    "5 lb",
    "250g",
    "340g",
    "1kg",
    "2 x 12oz",
    "12oz - 3 Pack",
    "1/2 lb",
    "4/5 lb",
    "Two 12 oz bags",
    "5#",
    "1,000g",
    "12 oz (340 g)",
    "2 Bags - 12 oz",
    "2 Bags (24 oz total)",
    "16oz",
    "5lb (4 bags or more)",
    "1 1/2 lb",
    "48/2 oz",
    "10 oz Tin x 2",
    "8oz Sample",
    "",
]
OPTIONS = [
    "Whole Bean",
    "Ground",
    "Espresso Grind",
    "1 Bag",
    "2 Bags",
    "3 bags",
    "12 oz / Whole Bean",
    "5 lb / Ground",
    "Default Title",
    "12oz x 2 bags",
    "Subscription - 12 oz",
    "Fine",
]
NOTES = [
    "cherry",
    "milk chocolate",
    "jasmine",
    "brown sugar",
    "blackberry",
    "lime",
    "caramel",
    "stone fruit",
    "a hint of cocoa",
    "bright citrus notes",
]
TYPES = [
    "Coffee",
    "Whole Bean Coffee",
    "Single Origin",
    "Blend",
    "Merchandise",
    "Tea",
    "Flavored Coffee",
    "",
    "Subscriptions",
    "Equipment",
    "Accessories",
]
TAGS = [
    "origin:Kenya",
    "roastlevel__light-roast",
    "process: Natural",
    "Notes: plum, cacao",
    "12oz",
    "Wholesale",
    "B2B Exclusive",
    "Green Coffee",
    "Brewing Equipment",
    "tea-like",
    "decaf",
    "single-origin",
    "variety:Caturra",
    "caffeine:decaf",
    "Size: 5 lb",
    "bundle-flat-discount:1.25",
]


def synthetic(n: int, seed: int) -> list[dict]:  # noqa: PLR0912 (one branch per product shape)
    rnd = random.Random(seed)
    out = []
    for i in range(n):
        kind = rnd.random()
        if kind < 0.25:
            title = rnd.choice(NOT_COFFEE)
        elif kind < 0.55:
            title = " ".join(
                x
                for x in (
                    rnd.choice(COUNTRIES),
                    rnd.choice(REGIONS + [""]),
                    rnd.choice(PROCESSES),
                    rnd.choice(VARIETALS + [""] * 3),
                )
                if x
            )
        elif kind < 0.7:
            grade = rnd.choice(["AA", "Supremo", "Peaberry", "Decaf", ""])
            title = f"{rnd.choice(DEMONYMS)} {grade}".strip()
        else:
            title = f"{rnd.choice(NAMES)} {rnd.choice(['Blend', '', 'Espresso', 'Decaf'])}".strip()
        if rnd.random() < 0.4:
            title += f" - {rnd.choice(SIZES)}".rstrip(" -")
        if rnd.random() < 0.05:
            title = title.replace("&", "&amp;amp;") + " &amp; Co"
        body_parts = []
        if rnd.random() < 0.5:
            body_parts.append(f"Origin: {rnd.choice(COUNTRIES)}")
        if rnd.random() < 0.4:
            body_parts.append(
                f"Grown in {rnd.choice(REGIONS)}, {rnd.choice(COUNTRIES)}, at "
                f"{rnd.randint(9, 22)}00-{rnd.randint(18, 25)}00 masl."
            )
        if rnd.random() < 0.5:
            body_parts.append(f"Tasting notes: {', '.join(rnd.sample(NOTES, 3))}.")
        if rnd.random() < 0.3:
            body_parts.append(f"Process: {rnd.choice(PROCESSES) or 'Washed'}")
        if rnd.random() < 0.3:
            body_parts.append(f"A {rnd.choice(SIZES) or '12 oz'} bag of freshly roasted coffee.")
        if rnd.random() < 0.15:
            body_parts.append("Brew 20 g of coffee with 320 g of water. Swiss Water Process decaf.")
        if rnd.random() < 0.1:
            body_parts.append("Also available in 5 lb bags.")
        nopt = rnd.choice([1, 1, 2, 3, 4])
        base = rnd.choice([12.0, 16.5, 18.0, 22.0, 45.0])
        options = []
        for j in range(nopt):
            otitle = rnd.choice(OPTIONS + SIZES)
            price = (
                round(base * (1 + 0.1 * j * rnd.choice([0, 1, 2])), 2)
                if rnd.random() < 0.95
                else None
            )
            stored = rnd.choice([None, None, 340, 454, 500, 907, 2268, 113])
            options.append([otitle, price, stored])
        out.append(
            {
                "id": f"synthetic:{i}",
                "title": title,
                "product_type": rnd.choice(TYPES),
                "tags": rnd.sample(TAGS, rnd.choice([0, 0, 1, 2, 3])),
                "grams": [o[2] for o in options],
                "body": "\n".join(body_parts),
                "handle": (
                    "-".join(title.lower().split())[:60] if rnd.random() < 0.7 else f"copy-of-{i}"
                ),
                "options": options,
            }
        )
    return out


def fixture_inputs(repo: Path) -> dict[str, list[dict]]:
    """The original's labelled train and validation inputs (not its test sets), read in place.

    Labels are dropped."""
    fx = repo / "tests" / "fixtures"
    out: dict[str, list[dict]] = {"classify": [], "extract": [], "bag": []}
    for line in (fx / "classifier_labels.jsonl").read_text().splitlines():
        d = json.loads(line)
        if d.get("set") not in ("train", "validation"):
            continue
        row = {
            "id": d["coffee_id"],
            "title": d["title"],
            "product_type": d["product_type"],
            "tags": d["tags"],
            "grams": d["grams"],
            "body": d["body"],
        }
        out["classify"].append(row)
        out["extract"].append(row)
    for line in (fx / "bag_grams_labels.jsonl").read_text().splitlines():
        d = json.loads(line)
        if not str(d.get("set", "")).startswith(("train", "validation")):
            continue
        out["bag"].append(
            {
                "id": d["coffee_id"],
                "title": d["title"],
                "body": d["body"],
                "tags": d["tags"],
                "handle": d["handle"],
                "options": [o[1:4] for o in d["options"]],
            }
        )
    return out


# --- the Python side ------------------------------------------------------------------------------


def python_answers(kind: str, inputs: list[dict], repeat: int) -> tuple[list, float]:
    # Imported here: the original repo is put on sys.path from --repo at run time.
    from coffeedata import bag_weight, classify, extract  # noqa: PLC0415
    from coffeedata.models import CatalogItem, Variant  # noqa: PLC0415

    def item(d: dict) -> CatalogItem:
        return CatalogItem(
            roaster_id="parity.example",
            product_id="1",
            handle="h",
            url="https://parity.example/products/h",
            title=d["title"],
            platform="shopify",
            product_type=d.get("product_type") or "",
            tags=d.get("tags") or [],
            variants=[
                Variant(variant_id=str(i), grams=g) for i, g in enumerate(d.get("grams") or [])
            ],
            body_text=d.get("body") or "",
        )

    def answer(d: dict):
        try:
            if kind == "classify":
                it = item(d)
                ok, why = classify.decision(it)
                return {"is_coffee": ok, "reason": why, "wholesale": classify.is_wholesale(it)}
            if kind == "extract":
                e = extract.rules(item(d))
                return {
                    "origin_country": e.origin_country,
                    "process": e.process,
                    "roast_level": e.roast_level,
                    "varietals": e.varietals,
                    "elevation_masl_min": e.elevation_masl_min,
                    "elevation_masl_max": e.elevation_masl_max,
                    "tasting_notes": e.tasting_notes,
                    "is_blend": e.is_blend,
                    "is_decaf": e.is_decaf,
                    "needs_llm": extract.needs_llm(e),
                }
            opts = [tuple(o) for o in d["options"]]
            return bag_weight.product_grams(
                d.get("title"), d.get("body"), opts, d.get("tags"), d.get("handle")
            )
        except (
            Exception
        ) as e:  # recorded, so a Python exception shows as a difference instead of stopping the run
            return {"error": type(e).__name__}

    answers: list = []
    start = time.perf_counter()
    for _ in range(max(1, repeat)):
        answers = [answer(d) for d in inputs]
    return answers, (time.perf_counter() - start) / max(1, repeat)


def worker(kind: str, inputs_path: Path, out_path: Path, repeat: int) -> None:
    inputs = [json.loads(line) for line in inputs_path.read_text().splitlines()]
    answers, secs = python_answers(kind, inputs, repeat)
    out_path.write_text("".join(json.dumps(a) + "\n" for a in answers))
    print(
        json.dumps({"items": len(inputs), "compute_s": secs, "peak_rss_kib": peak_rss_kib()}),
        file=sys.stderr,
    )


def peak_rss_kib() -> int | None:
    """This process's peak resident set (Linux VmHWM), in KiB.

    Measured in the process itself: a child's wait4 maxrss includes the memory of the
    parent it was forked from."""
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except OSError:
        pass
    return None


# --- running and comparing ------------------------------------------------------------------------


def run_child(
    cmd: list[str], stdin_path: Path | None, stdout_path: Path | None, env: dict | None = None
) -> dict:
    """Run one child: its wall time, and the compute time and peak RSS (MiB) it reports."""
    stdin = open(stdin_path, "rb") if stdin_path else subprocess.DEVNULL
    stdout = open(stdout_path, "wb") if stdout_path else subprocess.DEVNULL
    start = time.perf_counter()
    p = subprocess.Popen(cmd, stdin=stdin, stdout=stdout, stderr=subprocess.PIPE, env=env)
    err = p.stderr.read().decode()
    _, status, _ = os.wait4(p.pid, 0)
    wall = time.perf_counter() - start
    p.returncode = os.waitstatus_to_exitcode(status)
    if p.returncode != 0:
        raise SystemExit(f"{cmd[0]} failed ({p.returncode}): {err[-2000:]}")
    stats = json.loads(err.strip().splitlines()[-1])
    rss = stats.get("peak_rss_kib")
    return {
        "wall_s": round(wall, 4),
        "max_rss_mib": None if rss is None else round(rss / 1024, 1),
        "compute_s": round(stats["compute_s"], 6),
        "items": stats["items"],
    }


def compare(inputs: list[dict], py: list, rs: list) -> list[dict]:
    return [
        {"id": d["id"], "title": d.get("title"), "python": a, "rust": b}
        for d, a, b in zip(inputs, py, rs, strict=True)
        if a != b
    ]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--repo", type=Path, help="the coffee-data-tracker checkout (its src/ is imported)"
    )
    ap.add_argument("--rust-bin", type=Path, default=HERE.parent / "target" / "release" / "coffee")
    ap.add_argument("--n", type=int, default=20_000, help="synthetic products")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument(
        "--repeat", type=int, default=3, help="compute passes per process (the mean is reported)"
    )
    ap.add_argument(
        "--fixtures", action="store_true", help="also run the original's train/validation inputs"
    )
    ap.add_argument(
        "--show", type=int, default=15, help="differences to print per kind and input set"
    )
    ap.add_argument("--worker", choices=KINDS)
    ap.add_argument("--inputs", type=Path)
    ap.add_argument("--out", type=Path)
    a = ap.parse_args()
    if a.repo is None:
        ap.error("--repo is required")
    sys.path.insert(0, str(a.repo / "src"))
    if a.worker:
        worker(a.worker, a.inputs, a.out, a.repeat)
        return
    OUT.mkdir(exist_ok=True)
    sets = {"synthetic": {k: synthetic(a.n, a.seed) for k in KINDS}}
    if a.fixtures:
        sets["fixtures"] = fixture_inputs(a.repo)
    report: dict = {"n_synthetic": a.n, "seed": a.seed, "repeat": a.repeat, "results": []}
    for set_name, by_kind in sets.items():
        for kind in KINDS:
            inputs = by_kind[kind]
            inp = OUT / f"{set_name}_{kind}.in.jsonl"
            inp.write_text("".join(json.dumps(d) + "\n" for d in inputs))
            py_out, rs_out = (
                OUT / f"{set_name}_{kind}.py.jsonl",
                OUT / f"{set_name}_{kind}.rs.jsonl",
            )
            py = run_child(
                [
                    sys.executable,
                    __file__,
                    "--repo",
                    str(a.repo),
                    "--worker",
                    kind,
                    "--inputs",
                    str(inp),
                    "--out",
                    str(py_out),
                    "--repeat",
                    str(a.repeat),
                ],
                None,
                None,
            )
            rs = run_child(
                [str(a.rust_bin), "parity", kind, "--repeat", str(a.repeat)], inp, rs_out
            )
            pa = [json.loads(x) for x in py_out.read_text().splitlines()]
            ra = [json.loads(x) for x in rs_out.read_text().splitlines()]
            diffs = compare(inputs, pa, ra)
            (OUT / f"{set_name}_{kind}.diffs.json").write_text(json.dumps(diffs, indent=1))
            row = {
                "set": set_name,
                "kind": kind,
                "items": len(inputs),
                "differ": len(diffs),
                "python": py,
                "rust": rs,
                "speedup_compute": round(py["compute_s"] / max(rs["compute_s"], 1e-9), 1),
            }
            report["results"].append(row)
            print(
                f"{set_name:9} {kind:8} items={len(inputs):6} differ={len(diffs):4}  "
                f"compute py={py['compute_s']:.3f}s rs={rs['compute_s']:.4f}s "
                f"(x{row['speedup_compute']})  "
                f"wall py={py['wall_s']:.2f}s rs={rs['wall_s']:.2f}s  "
                f"rss py={py['max_rss_mib']}MiB "
                f"rs={rs['max_rss_mib']}MiB"
            )
            for d in diffs[: a.show]:
                print(
                    f"    {d['id']}: {d['title']!r}\n      py={d['python']}\n      rs={d['rust']}"
                )
    (OUT / "report.json").write_text(json.dumps(report, indent=1))
    print(f"report: {OUT / 'report.json'}")


if __name__ == "__main__":
    main()
