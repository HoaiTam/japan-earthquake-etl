"""DOC-01 link checker and runnable onboarding command regressions, offline."""
import ast
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).parents[1]
spec = importlib.util.spec_from_file_location("doc_links", ROOT / "scripts/check-docs.py")
docs = importlib.util.module_from_spec(spec); spec.loader.exec_module(docs)


class DocumentationTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def check(self, source, other="# Đúng `pin`\n"):
        file = self.root / "README.md"; file.write_text(source)
        (self.root / "other.md").write_text(other)
        return docs.check([file], self.root)

    def test_relative_root_anchor_and_unicode_links(self):
        count, errors = self.check("[local](other.md#đúng-pin) [root](/other.md#đúng-pin) [encoded](other.md#%C4%91%C3%BAng-pin)")
        self.assertEqual(3, count); self.assertEqual([], errors)

    def test_missing_target_anchor_and_path_escape_fail(self):
        _, errors = self.check("[x](missing.md) [y](other.md#absent) [z](../outside.md)")
        self.assertEqual(3, len(errors))
        self.assertEqual("missing heading anchor", errors[1][3])

    def test_code_examples_are_not_real_links(self):
        count, errors = self.check("```markdown\n[x](missing.md)\n```\n`[x](also-missing.md)`\n~~~\n[x](none.md)\n~~~\n")
        self.assertEqual(0, count); self.assertEqual([], errors)

    def test_external_links_are_not_fetched(self):
        count, errors = self.check("[x](https://example.invalid/not-fetched) [y](mailto:team@example.invalid)")
        self.assertEqual(2, count); self.assertEqual([], errors)

    def test_reference_and_image_links_and_spaces(self):
        (self.root / "image.png").write_bytes(b"fixture")
        (self.root / "has space.md").write_text("# Header\n")
        _, errors = self.check('[ref][id] ![image](image.png) [space](<has space.md#header>)\n[id]: other.md#đúng-pin\n')
        self.assertEqual([], errors)
        self.assertTrue(self.check("[missing][unknown]")[1])

    def test_duplicate_headings_and_explicit_anchor(self):
        _, errors = self.check('[x](other.md#same-1) [y](other.md#custom)', '# Same\n# Same\n<a id="custom"></a>\n')
        self.assertEqual([], errors)

    def test_local_only_target_is_not_portable_repository_documentation(self):
        self.check("[x](other.md)")
        _, errors = docs.check([self.root / "README.md"], self.root, {self.root / "README.md"})
        self.assertEqual("ignored/local-only target", errors[0][3])

    def test_source_symlink_is_not_read(self):
        (self.root / "target.md").write_text("private local document")
        source = self.root / "README.md"; source.symlink_to(self.root / "target.md")
        _, errors = docs.check([source], self.root)
        self.assertEqual("unsafe source path", errors[0][3])

    def test_onboarding_make_targets_exist(self):
        makefile = (ROOT / "Makefile").read_text()
        targets = set(re.findall(r"^([A-Za-z0-9_-]+):", makefile, re.M))
        for name in ("docs/runbooks/DOC-01_TEAM_ONBOARDING.md", "docs/LOCAL_OPERATIONS_RUNBOOK.md"):
            text = (ROOT / name).read_text()
            for target in re.findall(r"\bmake ([a-z][a-z0-9-]*)", text):
                self.assertIn(target, targets, name + ": make " + target)
            for script in re.findall(r"\bpython (scripts/[a-z0-9-]+\.py)", text):
                self.assertTrue((ROOT / script).is_file(), script)

    def test_onboarding_does_not_offer_destructive_recovery(self):
        for name in ("DOC-01_TEAM_ONBOARDING.md", "MLI-02_DATASET_BUILD.md"):
            source = (ROOT / "docs/runbooks" / name).read_text()
            for block in re.findall(r"```[^\n]*\n(.*?)```", source, re.S):
                self.assertNotRegex(block, r"\brm\s+-[a-z]*f|docker compose down -v|git reset --hard")


class ColabPortabilityEvidenceTest(unittest.TestCase):
    def test_thanhtris_documented_sha256_pins_match_json(self):
        evidence = ROOT / "docs/evidence/THANHTRIS_COLAB_PORTABILITY_20261117"
        markdown = evidence.with_suffix(".md").read_text(encoding="utf-8")
        metadata = json.loads(evidence.with_suffix(".json").read_text(encoding="utf-8"))
        pilot = metadata["pilot"]
        local = metadata["local_exp01_gate"]
        adaptive = metadata["local_exp03_adaptive_inspection"]
        cloud = metadata["cloud_colab_session"]
        documented_pins = {
            "Source identity SHA-256": metadata["source_sha256"],
            "Archive ZIP SHA-256": pilot["zip_sha256"],
            "**Handoff SHA-256": pilot["handoff_sha256"],
            "Features Parquet SHA-256": pilot["feature_sha256"],
            "Checksums Index SHA-256": pilot["index_sha256"],
            "Receipt SHA-256 (local)": pilot["local_pilot_receipt_sha256"],
            "**Handoff Archive (": local["handoff_zip_sha256"],
            "**Handoff Receipt (": local["handoff_receipt_sha256"],
            "Local Smoke Report SHA-256": local["local_smoke_sha256"],
            "Inspection report SHA-256": adaptive["inspection_report_sha256"],
            "(SHA nguồn ": cloud["notebook_source_sha256"],
            "**Executed Notebook (": cloud["executed_notebook_sha256"],
            "**Output Archive (": cloud["output_zip_sha256"],
            "  - `colab-report.json`:": cloud["colab_report_sha256"],
            "  - `output-checksums.json`:": cloud["output_checksums_sha256"],
            "  - `pilot-receipt.json`:": pilot["colab_pilot_receipt_sha256"],
        }
        for name, artifact in metadata["drive_handoff"]["artifacts"].items():
            documented_pins[f"| `{name}` |"] = artifact["sha256"]

        sha256 = r"\A[0-9a-fA-F]{64}\Z"
        for expected in (*documented_pins.values(), local["notebook_sha256"], adaptive["notebook_sha256"]):
            self.assertRegex(expected, sha256)
        for marker, expected in documented_pins.items():
            with self.subTest(pin=marker):
                lines = [line for line in markdown.splitlines() if marker in line]
                self.assertEqual(1, len(lines))
                tokens = re.findall(r"`([^`]+)`", lines[0])
                self.assertTrue(tokens)
                actual = tokens[-1]
                self.assertRegex(actual, sha256)
                self.assertEqual(expected, actual)


class Demo02RehearsalGateTest(unittest.TestCase):
    GATE_SCRIPT = ROOT / "scripts/verify-rehearsal-preflight.py"
    PREFLIGHT_SCRIPT = ROOT / "scripts/demo-preflight.py"
    REPORT_SCRIPT = ROOT / "scripts/generate-experiment-report.py"
    RUNBOOK = ROOT / "docs/runbooks/DEMO-02_REHEARSAL.md"
    MANIFEST_V1 = ROOT / "config/demo/demo_package_manifest_v1.json"
    MANIFEST_V2 = ROOT / "config/demo/demo_package_manifest_v2.json"
    MLI04_OFFICIAL_JSON = ROOT / "docs/evidence/MLI-04_OFFICIAL_READBACK_20261124.json"
    MLI04_OFFICIAL_SHA_LF = "d2d1ed3082cbcdc2b1c835a7ad315ca7d85f608d0fc32dab0aaee97efe6ef175"

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.staging_root = Path(self.temp.name) / "demo-02"
        self.staging_root.mkdir(parents=True, exist_ok=True)
        self._counter = 0

    def _fresh_session_dir(self, prefix: str) -> Path:
        self._counter += 1
        session_dir = self.staging_root / f"{prefix}-{self._counter:02d}"
        session_dir.mkdir(parents=False, exist_ok=False)
        return session_dir

    def _optimized_env(self) -> dict[str, str]:
        env = dict(os.environ)
        env["PYTHONOPTIMIZE"] = "1"
        return env

    def _run_step_a_and_b(
        self,
        *,
        mode: str,
        session_dir: Path,
        manifest_path: Path | None = None,
        synthetic_preflight_payload: dict | None = None,
        require_local_receipt: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        env = self._optimized_env()
        json_name = "preflight-pilot.json" if mode == "pilot" else "preflight-official.json"
        preflight_json = session_dir / json_name

        if synthetic_preflight_payload is not None:
            preflight_json.write_text(
                json.dumps(synthetic_preflight_payload, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
        else:
            if manifest_path is None:
                raise ValueError("manifest_path is required when synthetic_preflight_payload is None")
            step_preflight = subprocess.run(
                [
                    sys.executable,
                    "-O",
                    "-B",
                    str(self.PREFLIGHT_SCRIPT),
                    "--manifest",
                    str(manifest_path),
                    "--output-report",
                    str(preflight_json),
                ],
                cwd=str(ROOT),
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
            )
            if step_preflight.returncode != 0:
                return step_preflight

        gate_cmd = [
            sys.executable,
            "-O",
            "-B",
            str(self.GATE_SCRIPT),
            "--mode",
            mode,
            "--preflight-json",
            str(preflight_json),
        ]
        if require_local_receipt:
            gate_cmd.append("--require-local-receipt")
        step_gate = subprocess.run(
            gate_cmd,
            cwd=str(ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        if step_gate.returncode != 0:
            return step_gate

        if mode == "pilot":
            return subprocess.run(
                [
                    sys.executable,
                    "-O",
                    "-B",
                    str(self.REPORT_SCRIPT),
                    "--mode",
                    "development",
                    "--input-json",
                    str(ROOT / "docs/evidence/EXP-04_PILOT_EVALUATION.json"),
                    "--output-md",
                    str(session_dir / "MLI-04_DEVELOPMENT_ONLY.md"),
                ],
                cwd=str(ROOT),
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )

        lf_copy = session_dir / "MLI-04_OFFICIAL_READBACK_20261124.json"
        lf_copy.write_bytes(self.MLI04_OFFICIAL_JSON.read_bytes().replace(b"\r\n", b"\n"))
        return subprocess.run(
            [
                sys.executable,
                "-O",
                "-B",
                str(self.REPORT_SCRIPT),
                "--mode",
                "official",
                "--input-json",
                str(lf_copy),
                "--evidence-sha256",
                self.MLI04_OFFICIAL_SHA_LF,
                "--output-md",
                str(session_dir / "MLI-04_OFFICIAL_READBACK.md"),
            ],
            cwd=str(ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )

    @staticmethod
    def _ready_v2_payload() -> dict:
        return {
            "schema_version": "demo-preflight-report-v2",
            "task_id": "DEMO-01",
            "overall_status": "PASS_OFFICIAL_READY",
            "demo_package_prepared": True,
            "official_release_ready": True,
            "depends_on_power_bi": False,
            "stage_40_year_rerun_required": False,
            "verified_evidence_count": 17,
            "pending_official_gates": [],
            "local_research_receipt": {"checked": False},
        }

    def test_gate_helper_and_runbook_do_not_rely_on_assert_and_pin_python3(self):
        self.assertTrue(self.GATE_SCRIPT.is_file())
        tree = ast.parse(self.GATE_SCRIPT.read_text(encoding="utf-8"))
        assert_nodes = [node for node in ast.walk(tree) if isinstance(node, ast.Assert)]
        self.assertEqual([], assert_nodes, "verify-rehearsal-preflight.py must not use assert")

        runbook_text = self.RUNBOOK.read_text(encoding="utf-8")
        blocks = re.findall(r"~~~bash\n(.*?)~~~", runbook_text, re.S)
        self.assertEqual(4, len(blocks))
        for block in blocks:
            self.assertNotIn("assert ", block)
            self.assertIn('PYTHON_BIN="${PYTHON_BIN:-python3}"', block)
        self.assertIn("--mode pilot", blocks[0])
        self.assertIn("scripts/verify-rehearsal-preflight.py", blocks[0])
        self.assertIn("--mode official", blocks[2])
        self.assertIn("scripts/verify-rehearsal-preflight.py", blocks[2])

    def test_valid_pilot_and_official_modes_pass_and_render_in_fresh_dirs_under_optimize(self):
        pilot_dir = self._fresh_session_dir("pilot-ok")
        res_pilot = self._run_step_a_and_b(
            mode="pilot",
            session_dir=pilot_dir,
            manifest_path=self.MANIFEST_V1,
        )
        self.assertEqual(0, res_pilot.returncode, res_pilot.stderr)
        self.assertTrue((pilot_dir / "preflight-pilot.json").is_file())
        self.assertTrue((pilot_dir / "MLI-04_DEVELOPMENT_ONLY.md").is_file())

        official_dir = self._fresh_session_dir("official-ok")
        if self.MANIFEST_V2.is_file():
            res_official = self._run_step_a_and_b(
                mode="official",
                session_dir=official_dir,
                manifest_path=self.MANIFEST_V2,
            )
        else:
            res_official = self._run_step_a_and_b(
                mode="official",
                session_dir=official_dir,
                synthetic_preflight_payload=self._ready_v2_payload(),
            )
        self.assertEqual(0, res_official.returncode, res_official.stderr)
        self.assertTrue((official_dir / "preflight-official.json").is_file())
        self.assertTrue((official_dir / "MLI-04_OFFICIAL_READBACK.md").is_file())

    def test_wrong_mode_manifests_fail_closed_under_pythonoptimize_without_rendering(self):
        # v1 manifest passed into official mode: preflight writes PENDING JSON, gate MUST exit != 0 under -O
        v1_in_official = self._fresh_session_dir("official-wrong-v1")
        res_v1_official = self._run_step_a_and_b(
            mode="official",
            session_dir=v1_in_official,
            manifest_path=self.MANIFEST_V1,
        )
        self.assertNotEqual(0, res_v1_official.returncode)
        self.assertIn("Preflight status mismatch", res_v1_official.stderr)
        self.assertTrue((v1_in_official / "preflight-official.json").is_file())
        diag = json.loads((v1_in_official / "preflight-official.json").read_text(encoding="utf-8"))
        self.assertEqual("PREPARED_PENDING_OFFICIAL_GATES", diag["overall_status"])
        self.assertFalse((v1_in_official / "MLI-04_OFFICIAL_READBACK.md").exists())

        # v2 ready output passed into pilot mode: gate MUST exit != 0 under -O and block pilot report render
        v2_in_pilot = self._fresh_session_dir("pilot-wrong-v2")
        if self.MANIFEST_V2.is_file():
            res_v2_pilot = self._run_step_a_and_b(
                mode="pilot",
                session_dir=v2_in_pilot,
                manifest_path=self.MANIFEST_V2,
            )
        else:
            res_v2_pilot = self._run_step_a_and_b(
                mode="pilot",
                session_dir=v2_in_pilot,
                synthetic_preflight_payload=self._ready_v2_payload(),
            )
        self.assertNotEqual(0, res_v2_pilot.returncode)
        self.assertIn("Preflight status mismatch", res_v2_pilot.stderr)
        self.assertFalse((v2_in_pilot / "MLI-04_DEVELOPMENT_ONLY.md").exists())

    def test_missing_manifest_and_unverified_local_receipt_fail_closed_in_fresh_dirs(self):
        missing = ROOT / "config/demo/does_not_exist_manifest.json"
        for mode, report_name, json_name in (
            ("pilot", "MLI-04_DEVELOPMENT_ONLY.md", "preflight-pilot.json"),
            ("official", "MLI-04_OFFICIAL_READBACK.md", "preflight-official.json"),
        ):
            session_dir = self._fresh_session_dir(f"{mode}-missing")
            res = self._run_step_a_and_b(
                mode=mode,
                session_dir=session_dir,
                manifest_path=missing,
            )
            self.assertNotEqual(0, res.returncode)
            self.assertFalse((session_dir / json_name).exists())
            self.assertFalse((session_dir / report_name).exists())

        receipt_dir = self._fresh_session_dir("official-missing-receipt")
        res_receipt = self._run_step_a_and_b(
            mode="official",
            session_dir=receipt_dir,
            synthetic_preflight_payload=self._ready_v2_payload(),
            require_local_receipt=True,
        )
        self.assertNotEqual(0, res_receipt.returncode)
        self.assertIn("Preflight status mismatch", res_receipt.stderr)
        self.assertFalse((receipt_dir / "MLI-04_OFFICIAL_READBACK.md").exists())


if __name__ == "__main__": unittest.main()
