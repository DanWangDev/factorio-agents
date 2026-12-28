"""Unit tests for repository governance, Release Please, CI workflows, ADRs, and bilingual READMEs."""

from __future__ import annotations

import json
import pathlib
import re

import pytest
import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
CONVENTIONAL_COMMIT_RE = (
    r"^(feat|fix|docs|style|refactor|perf|test|build|ci|chore|revert)"
    r"(\([a-z0-9._-]+\))?(!)?: .+"
)
MARKDOWN_LINK_RE = re.compile(r"!?\[[^\]]+\]\(([^)]+)\)")
MERMAID_BLOCK_RE = re.compile(r"```mermaid\n(.*?)\n```", re.DOTALL)


def _workflow_triggers(workflow: dict[object, object]) -> dict[str, object]:
    # PyYAML 1.1 parses bare `on:` as boolean True.
    triggers = workflow.get("on")
    if triggers is None:
        triggers = workflow.get(True)
    assert isinstance(triggers, dict), "workflow must define an `on:` trigger mapping"
    return triggers


@pytest.mark.unit
def test_release_please_config_and_manifest() -> None:
    config_path = REPO_ROOT / "release-please-config.json"
    manifest_path = REPO_ROOT / ".release-please-manifest.json"

    config = json.loads(config_path.read_text(encoding="utf-8"))
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    assert config["release-type"] == "simple"
    assert config["include-component-in-tag"] is False
    assert "$schema" in config and "release-please" in config["$schema"]

    root_pkg = config["packages"]["."]
    assert root_pkg["changelog-path"] == "CHANGELOG.md"
    assert root_pkg["bump-minor-pre-major"] is True
    assert root_pkg["bump-patch-for-minor-pre-major"] is True

    assert "." in manifest
    assert re.fullmatch(r"\d+\.\d+\.\d+", manifest["."])


@pytest.mark.unit
def test_release_please_workflow_yaml() -> None:
    workflow_path = REPO_ROOT / ".github" / "workflows" / "release-please.yml"
    workflow = yaml.safe_load(workflow_path.read_text(encoding="utf-8"))

    triggers = _workflow_triggers(workflow)
    assert "push" in triggers
    assert "main" in triggers["push"]["branches"]

    assert workflow["permissions"] == {
        "contents": "write",
        "pull-requests": "write",
    }

    jobs = workflow["jobs"]
    assert "release-please" in jobs
    steps = jobs["release-please"]["steps"]
    assert any(
        step.get("uses") == "googleapis/release-please-action@v4"
        for step in steps
    )


@pytest.mark.unit
def test_ci_workflow_yaml_and_conventional_commit_regex() -> None:
    workflow_path = REPO_ROOT / ".github" / "workflows" / "ci.yml"
    raw_text = workflow_path.read_text(encoding="utf-8")
    workflow = yaml.safe_load(raw_text)

    triggers = _workflow_triggers(workflow)
    assert "push" in triggers and "main" in triggers["push"]["branches"]
    assert "pull_request" in triggers and "main" in triggers["pull_request"]["branches"]
    assert "edited" in triggers["pull_request"]["types"]

    jobs = workflow["jobs"]
    assert "unit-tests" in jobs
    unit_steps = jobs["unit-tests"]["steps"]
    assert any(
        step.get("with", {}).get("python-version") == "3.12"
        for step in unit_steps
    )
    unit_run_commands = "\n".join(str(step.get("run", "")) for step in unit_steps)
    assert "pytest" in unit_run_commands
    assert "pyyaml" in unit_run_commands
    assert "pytest -m unit -v -W error" in unit_run_commands

    assert "pr-title" in jobs
    pr_title_job = jobs["pr-title"]
    assert "pull_request" in str(pr_title_job.get("if", ""))
    pr_title_steps = pr_title_job["steps"]
    pr_run_commands = "\n".join(str(step.get("run", "")) for step in pr_title_steps)
    assert CONVENTIONAL_COMMIT_RE in pr_run_commands
    assert "github.event.pull_request.title" not in pr_run_commands
    assert any(
        "github.event.pull_request.title" in str(step.get("env", {}).get("PR_TITLE", ""))
        for step in pr_title_steps
    )

    for valid in (
        "feat(docs): add bilingual README and ADRs",
        "fix(rcon)!: close stalled TCP socket",
        "ci: add release-please automation",
        "docs: update setup guide",
    ):
        assert re.match(CONVENTIONAL_COMMIT_RE, valid), f"expected valid PR title: {valid}"

    for invalid in (
        "Add feature without prefix",
        "feature(mod): invalid type name",
        "feat(Mod): uppercase scope not allowed",
        "fix:",
    ):
        assert not re.match(CONVENTIONAL_COMMIT_RE, invalid), f"expected invalid PR title: {invalid}"


@pytest.mark.unit
def test_pull_request_template_required_sections() -> None:
    template_path = REPO_ROOT / ".github" / "PULL_REQUEST_TEMPLATE.md"
    text = template_path.read_text(encoding="utf-8")

    for required in (
        "## Why",
        "## What changed",
        "## Verification",
        "Unit:",
        "Live:",
        "Perf:",
        "Dev Agent",
        "Review Agent",
        "Testing Agent",
        "docs/adr/",
    ):
        assert required in text, f"missing {required!r} in PULL_REQUEST_TEMPLATE.md"


@pytest.mark.unit
def test_bilingual_readmes_cross_link_mermaid_and_links() -> None:
    en_path = REPO_ROOT / "README.md"
    zh_path = REPO_ROOT / "README.zh-CN.md"

    en_text = en_path.read_text(encoding="utf-8")
    zh_text = zh_path.read_text(encoding="utf-8")

    assert "(README.zh-CN.md)" in en_text
    assert "(README.md)" in zh_text

    for readme_path, content in ((en_path, en_text), (zh_path, zh_text)):
        mermaid_blocks = MERMAID_BLOCK_RE.findall(content)
        assert mermaid_blocks, f"{readme_path.name} must contain a mermaid architecture diagram"
        for block in mermaid_blocks:
            first_line = block.strip().splitlines()[0].strip()
            assert first_line.startswith(("flowchart TD", "flowchart LR")), (
                f"{readme_path.name} mermaid block must start with flowchart TD or flowchart LR"
            )
            assert "<br" not in block.lower() and "<b>" not in block.lower(), (
                f"{readme_path.name} mermaid block must not contain HTML tags"
            )

        for target in MARKDOWN_LINK_RE.findall(content):
            cleaned = target.strip().split()[0]
            if cleaned.startswith(("http://", "https://", "mailto:", "#")):
                continue
            rel_path = cleaned.split("#", 1)[0]
            resolved = (readme_path.parent / rel_path).resolve()
            assert resolved.exists(), f"broken relative link {target!r} in {readme_path.name}"


@pytest.mark.unit
def test_adr_index_and_required_sections() -> None:
    adr_dir = REPO_ROOT / "docs" / "adr"
    index_path = adr_dir / "README.md"
    assert index_path.is_file()
    index_text = index_path.read_text(encoding="utf-8")

    adr_files = sorted(adr_dir.glob("[0-9][0-9][0-9][0-9]-*.md"))
    assert len(adr_files) >= 5, f"expected at least 5 ADRs, found {len(adr_files)}"

    for adr_file in adr_files:
        assert adr_file.name in index_text, f"{adr_file.name} missing from docs/adr/README.md"
        adr_text = adr_file.read_text(encoding="utf-8")
        for heading in ("## Status", "## Context", "## Decision", "## Consequences"):
            assert heading in adr_text, f"{adr_file.name} missing section {heading!r}"


@pytest.mark.unit
def test_agents_and_contributing_governance_docs() -> None:
    agents_text = (REPO_ROOT / "AGENTS.md").read_text(encoding="utf-8")
    contributing_text = (REPO_ROOT / "CONTRIBUTING.md").read_text(encoding="utf-8")

    for name, text in (("AGENTS.md", agents_text), ("CONTRIBUTING.md", contributing_text)):
        for required in (
            "Dev Agent",
            "Review Agent",
            "Testing Agent",
            "Conventional Commit",
            "Release Please",
            "zero-shared-context",
        ):
            assert required.lower() in text.lower(), f"{name} missing {required!r}"


@pytest.mark.unit
def test_governance_files_use_lf_line_endings() -> None:
    tracked_files = [
        REPO_ROOT / "release-please-config.json",
        REPO_ROOT / ".release-please-manifest.json",
        REPO_ROOT / ".github" / "workflows" / "release-please.yml",
        REPO_ROOT / ".github" / "workflows" / "ci.yml",
        REPO_ROOT / ".github" / "PULL_REQUEST_TEMPLATE.md",
        REPO_ROOT / "AGENTS.md",
        REPO_ROOT / "CONTRIBUTING.md",
        REPO_ROOT / "README.md",
        REPO_ROOT / "README.zh-CN.md",
        REPO_ROOT / "docs" / "adr" / "README.md",
        REPO_ROOT / "bridge" / "tests" / "test_repo_governance.py",
        *sorted((REPO_ROOT / "docs" / "adr").glob("[0-9][0-9][0-9][0-9]-*.md")),
    ]
    for path in tracked_files:
        raw = path.read_bytes()
        assert b"\r" not in raw, f"{path.relative_to(REPO_ROOT)} contains CRLF bytes"
