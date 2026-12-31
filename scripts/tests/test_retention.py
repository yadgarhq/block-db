"""`retention.tombstoneDays` and `retention.claimDays`, the two sweep windows
(stage B8, ADR-1721, ADR-1841).

The R-b class, as task-db's rows in the ADR-0705 list (block-db has no table
there yet): schema `required`, NO key in `values.yaml`, and the estate sets
them. `chart/ci/values.yaml` states 30 for both, so every offline render in
this repository renders a window.

ADR-1851: block-db is in neither the parent chart's `dependencies:` nor the
argocd estate values today, so both keys are required at once, with no
optional release first.

The Rust half (`tests/chart_retention.rs`) reads the files; this half renders,
because CI's `cargo test` job has no helm and the `precommit` job does.
Assertions name the key, never helm's own sentence, which differs across helm
releases (see `test_values_schema.py`).
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

CHART = Path(__file__).resolve().parents[2] / "chart"
CI_VALUES = CHART / "ci" / "values.yaml"
WINDOWS = {
    "RETENTION_TOMBSTONE_DAYS": "tombstoneDays",
    "RETENTION_CLAIM_DAYS": "claimDays",
}


def render(*arguments: str, values: Path = CI_VALUES) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["helm", "template", "block-db", str(CHART), "-f", str(values), *arguments],
        capture_output=True,
        text=True,
        check=False,
    )


def rendered_value(manifest: str, variable: str) -> str:
    lines = manifest.splitlines()
    for i, line in enumerate(lines):
        if line.strip() == f"- name: {variable}":
            return lines[i + 1].strip()
    raise AssertionError(f"{variable} is not rendered at all")


def without_retention(tmp_path: Path, keep: str | None) -> Path:
    """The CI values with the `retention` block cut, or with only `keep` left."""
    text = CI_VALUES.read_text()
    head = text[: text.index("\nretention:\n") + 1]
    if keep is not None:
        head += f"retention:\n  {keep}: 30\n"
    path = tmp_path / "values.yaml"
    path.write_text(head)
    return path


def test_the_ci_values_render_both_variables() -> None:
    result = render()
    assert result.returncode == 0, result.stderr
    for variable in WINDOWS:
        assert rendered_value(result.stdout, variable) == 'value: "30"'


@pytest.mark.parametrize(("tombstone", "claim"), [("1", "2"), ("90", "45"), ("3650", "3650")])
def test_a_value_inside_the_bounds_renders(tombstone: str, claim: str) -> None:
    result = render(
        "--set", f"retention.tombstoneDays={tombstone}", "--set", f"retention.claimDays={claim}"
    )
    assert result.returncode == 0, result.stderr
    assert rendered_value(result.stdout, "RETENTION_TOMBSTONE_DAYS") == f'value: "{tombstone}"'
    assert rendered_value(result.stdout, "RETENTION_CLAIM_DAYS") == f'value: "{claim}"'


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("tombstoneDays", "0"),
        ("tombstoneDays", "3651"),
        ("claimDays", "1"),
        ("claimDays", "3651"),
    ],
)
def test_a_value_outside_the_bounds_is_refused_naming_the_key(key: str, value: str) -> None:
    result = render("--set", f"retention.{key}={value}")
    assert result.returncode != 0
    assert key in result.stderr, result.stderr


# The root `required` names `retention` (yaadgaar 1449, ADR-1851 step 3), so the
# SCHEMA refuses a values set without the block, before any template runs. The
# wording differs across helm releases; both shapes name the key `retention`:
#   (3.20.2, 4.x) "at '': missing property 'retention'"
#   (3.18.4)      "- (root): retention is required"
SCHEMA_REFUSES_RETENTION = re.compile(
    r"missing propert(?:y|ies)[^\n]*'retention'|\(root\): retention is required"
)


def test_a_render_without_the_block_is_refused_by_the_schema(tmp_path: Path) -> None:
    result = render(values=without_retention(tmp_path, None))
    assert result.returncode != 0
    assert SCHEMA_REFUSES_RETENTION.search(result.stderr), result.stderr


def test_a_render_with_the_block_renders() -> None:
    result = render()
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(("keep", "missing"), [("claimDays", "tombstoneDays"), ("tombstoneDays", "claimDays")])
def test_a_render_without_one_key_fails_naming_it(tmp_path: Path, keep: str, missing: str) -> None:
    result = render(values=without_retention(tmp_path, keep))
    assert result.returncode != 0
    assert missing in result.stderr, result.stderr


def test_a_typo_under_retention_is_refused() -> None:
    result = render("--set", "retention.tombstoneDay=30")
    assert result.returncode != 0
    assert "tombstoneDay" in result.stderr, result.stderr
