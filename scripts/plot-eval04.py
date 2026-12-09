#!/usr/bin/env python3
"""Render EVAL-04 figures from verified, already-completed experiment artifacts."""

import argparse
import hashlib
import html
import json
import math
import statistics
import zipfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


ROOT = Path(__file__).resolve().parents[1] / "docs/evidence"
ALGORITHMS = {
    "WINDOW": ("Window", "baselines/window"),
    "DBSCAN": ("DBSCAN", "baselines/dbscan"),
    "HDBSCAN_GLOBAL": ("HDBSCAN Global", "baselines/hdbscan_global"),
    "HDBSCAN_ADAPTIVE": ("HDBSCAN Adaptive", "adaptive/hdbscan_adaptive"),
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    with path.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def indexed(rows, key):
    result = {row[key]: row for row in rows}
    require(len(result) == len(rows), f"Duplicate {key}")
    return result


def select_windows(details):
    windows = {name: indexed(details[name]["window_evaluations"], "mainshock_id") for name in ALGORITHMS}
    counts = {mid: row["candidate_count"] for mid, row in windows["WINDOW"].items()}
    for name, items in windows.items():
        require({mid: row["candidate_count"] for mid, row in items.items()} == counts, f"Cohort mismatch: {name}")
    median = statistics.median(counts.values())

    def distance_key(mid):
        return abs(counts[mid] - median), mid

    def statuses(mid, names):
        return {windows[name][mid]["window_result_status"] for name in names}

    density = tuple(name for name in ALGORITHMS if name != "WINDOW")
    typical = min((mid for mid in counts if statuses(mid, ALGORITHMS) == {"SUCCESS"}), key=distance_key)
    difficult = min((mid for mid in counts if statuses(mid, density) == {"SUCCESS", "FAILED"}), key=distance_key)
    return (typical, difficult), windows, median


def get_features(team_zip, dataset, selected):
    acceptance = json.loads((ROOT / "DAT-03_FINAL_ACCEPTANCE_20261116.json").read_bytes())
    require(digest(team_zip) == acceptance["zip_sha256"], "DAT-03 kit SHA mismatch")
    hits = {mid: [] for mid in selected}
    with zipfile.ZipFile(team_zip) as kit:
        require(hashlib.sha256(kit.read("handoff.json")).hexdigest() == acceptance["handoff_sha256"], "Handoff SHA mismatch")
        base = "bundles/REPRODUCTION/"
        manifest = json.loads(kit.read(base + "dataset_manifest.json"))
        for key in ("dataset_id", "collection_id", "gold_snapshot_id", "dataset_status"):
            require(str(manifest[key]) == str(dataset[key]), f"Kit manifest mismatch: {key}")
        columns = ["dataset_id", "mainshock_event_id", "candidate_event_id", "relative_time_role",
                   "dx_km", "dy_km", "delta_time_hours"]
        for shard in range(dataset["shard_count"]):
            part = f"{base}shard_{shard:05d}/features.parquet"
            table = pq.read_table(pa.BufferReader(kit.read(part)), columns=columns,
                                  filters=[("mainshock_event_id", "in", list(selected))],
                                  coerce_int96_timestamp_unit="us")
            for row in table.to_pylist():
                require(row["dataset_id"] == dataset["dataset_id"], "Feature dataset mismatch")
                hits[row["mainshock_event_id"]].append(row)
    return {mid: indexed(rows, "candidate_event_id") for mid, rows in hits.items()}


def read_panels(results, report, selected, windows, features):
    dataset_id = report["dataset"]["dataset_id"]
    pins = dict(report["exp02_cross_verification"]["algorithms"],
                HDBSCAN_ADAPTIVE=report["exp03_cross_verification"])
    panels = {mid: {} for mid in selected}
    for name, (_, subpath) in ALGORITHMS.items():
        folder = results / subpath
        marker = folder / "_SUCCESS.json"
        pin = pins[name]
        require(digest(marker) == pin["full_bundle_success_sha256"], f"Unpinned result: {name}")
        metadata = json.loads(marker.read_bytes())
        run_id = pin["run_id"]
        require((metadata["experiment_run_id"], metadata["dataset_id"], metadata["algorithm_name"]) ==
                (run_id, dataset_id, name), f"Result identity mismatch: {name}")
        tables = []
        for filename in ("memberships.parquet", "sequence_summary.parquet"):
            path = folder / filename
            require(digest(path) == metadata["checksums"][filename], f"Result checksum mismatch: {name}/{filename}")
            tables.append(pq.read_table(path, filters=[("mainshock_event_id", "in", list(selected))]).to_pylist())
        memberships, summary_rows = tables
        summaries = indexed(summary_rows, "mainshock_event_id")
        require(set(summaries) == set(selected), f"Missing summary: {name}")
        for mid in selected:
            summary, expected = summaries[mid], windows[name][mid]
            members = indexed([r for r in memberships if r["mainshock_event_id"] == mid], "candidate_event_id")
            require(members.keys() == features[mid].keys() and
                    len(members) == summary["candidate_count"] == expected["candidate_count"],
                    f"Candidate set mismatch: {name}/{mid}")
            require((summary["experiment_run_id"], summary["dataset_id"], summary["algorithm_name"]) ==
                    (run_id, dataset_id, name), f"Wrong summary run: {name}/{mid}")
            for key in ("window_result_status", "failure_reason_code"):
                require(summary[key] == expected[key], f"Summary mismatch: {name}/{mid}/{key}")
            count = summary["aftershock_count"]
            # EXP-04 counts zero POST rows on failure; the source summary retains null.
            expected_count = 0 if summary["window_result_status"] == "FAILED" and count is None else count
            require(expected_count == expected["aftershock_count"], f"Summary POST mismatch: {name}/{mid}")
            groups = {}
            for cid, row in members.items():
                role = row["event_role_candidate"]
                require(role == features[mid][cid]["relative_time_role"] and
                        (row["experiment_run_id"], row["dataset_id"], row["algorithm_name"]) ==
                        (run_id, dataset_id, name), f"Membership identity or role mismatch: {name}/{mid}")
                require((role == "MAINSHOCK") == (cid == mid), f"Mainshock identity mismatch: {name}/{mid}")
                groups[cid] = ("main" if role == "MAINSHOCK" else
                               "post" if role == "POST" and row["is_sequence_member"] else
                               "noise" if row["is_noise"] else "other")
            require(mid in groups and list(groups.values()).count("post") == expected_count,
                    f"POST count mismatch: {name}/{mid}")
            panels[mid][name] = (summary, groups)
    return panels


def text(x, y, label, size=14, color="#334155", anchor="start", bold=False):
    weight = ' font-weight="700"' if bold else ""
    return f'<text x="{x}" y="{y}" font-size="{size}" fill="{color}" text-anchor="{anchor}"{weight}>{html.escape(label)}</text>'


def line(x1, y1, x2, y2, color="#dce4ed", width=1, dashed=False):
    dash = ' stroke-dasharray="4 4"' if dashed else ""
    return f'<line x1="{x1:.2f}" y1="{y1:.2f}" x2="{x2:.2f}" y2="{y2:.2f}" stroke="{color}" stroke-width="{width}"{dash}/>'


def rect(x, y, w, h, color):
    return f'<rect x="{x}" y="{y}" width="{w:.2f}" height="{h:.2f}" fill="{color}"/>'


def mark(group, x, y):
    if group == "main":
        points = f"{x:.2f},{y-7:.2f} {x+7:.2f},{y:.2f} {x:.2f},{y+7:.2f} {x-7:.2f},{y:.2f}"
        return f'<polygon points="{points}" fill="#a32b78" stroke="#ffffff" stroke-width="1.4"/>'
    if group == "noise":
        return line(x-3, y-3, x+3, y+3, "#aa471b", 1.5) + line(x-3, y+3, x+3, y-3, "#aa471b", 1.5)
    fill, edge = ("#007d85", "#ffffff") if group == "post" else ("#ffffff", "#64748b")
    r = 4.4 if group == "post" else 3.5
    return f'<circle cx="{x:.2f}" cy="{y:.2f}" r="{r}" fill="{fill}" stroke="{edge}" stroke-width="1.15"/>'


def ticks(lo, hi):
    if lo == hi:
        hi = lo + 1
    target = (hi - lo) / 4
    unit = 10 ** math.floor(math.log10(target))
    step = next(n * unit for n in (1, 2, 5, 10) if n * unit >= target)
    return [round(i * step, 10) for i in range(math.floor(lo / step), math.ceil(hi / step) + 1)]


def svg(width, height, title, pieces):
    return "\n".join([
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img">',
        f"<title>{html.escape(title)}</title>", rect(0, 0, width, height, "#ffffff"),
        '<g font-family="Arial, Helvetica, sans-serif">', *pieces, "</g>", "</svg>", "",
    ])


def scatter(title, mid, features, panels, *, spatial=False):
    if spatial:
        points = {cid: (r["dx_km"], r["dy_km"]) for cid, r in features.items()}
    else:
        points = {cid: (r["delta_time_hours"] / 24, math.hypot(r["dx_km"], r["dy_km"]))
                  for cid, r in features.items()}
    require(all(math.isfinite(v) for p in points.values() for v in p) and points[mid] == (0, 0),
            f"Invalid relative coordinates: {mid}")
    if spatial:
        # Shared symmetric limits and a square drawing area: a km has the same
        # length in either direction and (0, 0) stays at the center of every pane.
        bound = max(1.0, max(abs(v) for p in points.values() for v in p))
        xt = yt = ticks(-bound, bound)
        xp = yp = (xt[-1] - xt[0]) * .035
        xlabel, ylabel = "dx (km) • Tây (−) / Đông (+)", "dy (km) • Nam (−) / Bắc (+)"
    else:
        xt = ticks(min(p[0] for p in points.values()), max(p[0] for p in points.values()))
        yt = ticks(0, max(p[1] for p in points.values()))
        xp = (xt[-1] - xt[0]) * .035
        yp = yt[-1] * .05
        xlabel, ylabel = "Thời gian so với trận chính (ngày)", "Khoảng cách ngang (km)"
    out = [text(36, 46, title, 29, "#142238", bold=True),
           text(36, 74, f"REPRODUCTION • {len(points)} ứng viên/ô • {mid}", 13, "#52627a")]
    for i, (name, (label, _)) in enumerate(ALGORITHMS.items()):
        summary, groups = panels[name]
        if spatial:
            ox, oy = 158 + (i % 2) * 434, 100 + (i // 2) * 302
            left, top, width, height = ox, oy + 55, 218, 218
        else:
            ox, oy = 38 + (i % 2) * 502, 108 + (i // 2) * 258
            left, top, width, height = ox + 47, oy + 57, 397, 165

        def px(v):
            return left + (v - xt[0] + xp) * width / (xt[-1] - xt[0] + 2*xp)

        def py(v):
            return top + height - (v - yt[0] + yp) * height / (yt[-1] - yt[0] + 2*yp)

        failed = summary["window_result_status"] == "FAILED"
        reason = summary["failure_reason_code"]
        require(not failed or reason == "EXP_MAINSHOCK_CLASSIFIED_AS_NOISE", f"Unexpected failure: {reason}")
        status = ("Thất bại — trận chính bị gán nhiễu" if failed
                  else f"Thành công — {summary['aftershock_count']} ứng viên POST")
        out += [text(ox, oy + 15, label, 19, "#142238", bold=True),
                text(ox, oy + 39, status, 13, "#a13a17" if failed else "#52627a"),
                rect(left, top, width, height, "#f8fbfd")]
        for v in xt:
            out += [line(px(v), top, px(v), top+height),
                    text(round(px(v), 2), top+height+19, f"{v:g}", 12, anchor="middle")]
        for v in yt:
            out += [line(left, py(v), left+width, py(v)),
                    text(left-8, round(py(v)+4, 2), f"{v:g}", 12, anchor="end")]
        out.append(line(px(0), top, px(0), top+height, "#94a3b8", dashed=True))
        if spatial:
            out.append(line(left, py(0), left+width, py(0), "#94a3b8", dashed=True))
        for group in ("other", "noise", "post", "main"):
            for cid, p in sorted(points.items()):
                if groups[cid] == group:
                    out.append(mark(group, px(p[0]), py(p[1])))
    x_label_y, y_label_x, y_label_y, legend_y = (723, 92, 415, 762) if spatial else (643, 19, 361, 686)
    out += [text(520 if spatial else 540, x_label_y, xlabel, 15, anchor="middle"),
            f'<g transform="rotate(-90 {y_label_x} {y_label_y})">'
            f'{text(y_label_x, y_label_y, ylabel, 15, anchor="middle")}</g>']
    for x, group, label in [(80, "main", "Trận chính"), (264, "post", "Ứng viên dư chấn (POST)"),
                            (541, "noise", "Điểm bị gán nhiễu"), (763, "other", "Điểm khác, gồm PRE")]:
        out += [mark(group, x, legend_y), text(x+16, legend_y+5, label, 14)]
    return svg(1040, 792 if spatial else 716, title, out)


def comparison(repro, ext):
    left, scale = 228, 6.55
    title = "Tỷ lệ cửa sổ thành công theo thời kỳ"
    out = [text(37, 48, title, 29, "#142238", bold=True),
           text(37, 77, "Cùng quy tắc đã khóa • Thành công theo trạng thái cửa sổ, không phải accuracy", 14, "#52627a")]
    series = [("REPRODUCTION", repro, "evaluation_summary", "#0e727c"),
              ("EXTENSION", ext, "extension_evaluation_summary", "#6656a3")]
    for x, (split, _, _, color) in zip((37, 270), series):
        out += [rect(x, 104, 14, 12, color), text(x+23, 115, split, 13)]
    for v in range(0, 101, 20):
        x = left + scale * v
        out += [line(x, 147, x, 417), text(x, 441, f"{v}%", 12, anchor="middle")]
    for i, (name, (label, _)) in enumerate(ALGORITHMS.items()):
        top = 151 + 69*i
        out.append(text(37, top+23, label, 16, "#142238", bold=True))
        for offset, (split, report, key, color) in zip((0, 25), series):
            d = report[key]["algorithm_details"][name]
            total, success = d["total_windows"], d["success_windows"]
            require(report["dataset"]["dataset_split"] == split and
                    total == report["dataset"]["mainshock_count"] > 0 and
                    0 <= success <= total and total == success + d["failure_windows"],
                    f"Invalid success denominator: {split}/{name}")
            rate = success / total * 100
            value = f"{success}/{total}  ·  {rate:.1f}%".replace(".", ",")
            out += [rect(left, top+offset, rate*scale, 18, color),
                    text(round(left+rate*scale+10, 2), top+offset+14, value, 13)]
    return svg(1040, 465, title, out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--team-zip", type=Path, required=True)
    parser.add_argument("--results-root", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    repro_bytes = (ROOT / "EXP-04_OFFICIAL_REPRODUCTION.json").read_bytes()
    repro = json.loads(repro_bytes)
    ext = json.loads((ROOT / "EXP-05_EXTENSION_EVALUATION.json").read_bytes())
    require(repro["status"] == ext["status"] == "PASSED", "Unaccepted evaluation evidence")
    frozen = ext["frozen_rule_verification"]
    require(frozen["gate_status"] == "PASSED" and not frozen["parameter_tuning_applied_on_extension"]
            and frozen["frozen_from_dataset_id"] == repro["dataset"]["dataset_id"]
            and frozen["extension_dataset_id"] == ext["dataset"]["dataset_id"]
            and hashlib.sha256(repro_bytes.replace(b"\r\n", b"\n")).hexdigest()
            == frozen["exp04_report_normalized_lf_sha256"], "Invalid extension provenance")
    selected, windows, median = select_windows(repro["evaluation_summary"]["algorithm_details"])
    features = get_features(args.team_zip, repro["dataset"], selected)
    panels = read_panels(args.results_root, repro, selected, windows, features)
    plots = {
        "typical-window-spatial.svg": scatter("Phân bố theo tọa độ • Cửa sổ điển hình",
                                              selected[0], features[selected[0]], panels[selected[0]], spatial=True),
        "difficult-window-spatial.svg": scatter("Phân bố theo tọa độ • Cửa sổ khó",
                                                selected[1], features[selected[1]], panels[selected[1]], spatial=True),
        "typical-window.svg": scatter("Cửa sổ điển hình có đủ bốn kết quả", selected[0], features[selected[0]], panels[selected[0]]),
        "difficult-window.svg": scatter("Cửa sổ khó: các phương pháp không đồng thuận", selected[1], features[selected[1]], panels[selected[1]]),
        "success-by-period.svg": comparison(repro, ext),
    }
    args.output_dir.mkdir(parents=True, exist_ok=True)
    for filename, content in plots.items():
        (args.output_dir / filename).write_text(content, encoding="utf-8")
    print(f"Median candidate count: {median:g}. Wrote {len(plots)} figures.")
    for mid in selected:
        print(mid, len(features[mid]), {name: (s["window_result_status"], s["aftershock_count"])
                                        for name, (s, _) in panels[mid].items()})


if __name__ == "__main__":
    main()
