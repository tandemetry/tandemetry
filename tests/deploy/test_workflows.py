import re
import tomllib
from pathlib import Path
from typing import Any

import yaml

from tests.deploy.helm_tools import HELM_IMAGE

ROOT = Path(__file__).parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"
DEPENDABOT = ROOT / ".github" / "dependabot.yml"
PRE_COMMIT = ROOT / ".pre-commit-config.yaml"
PYPROJECT = ROOT / "pyproject.toml"
CHART = ROOT / "deploy" / "helm" / "tandemetry"
DOCKERFILES = [ROOT / "Dockerfile", *sorted((ROOT / "deploy").rglob("Dockerfile"))]
PINNED_ACTION = re.compile(r"uses: [\w.-]+/[\w./-]+@[0-9a-f]{40} # v\d+\.\d+\.\d+")
DIGEST = r"@sha256:[0-9a-f]{64}"
IMAGE_REFERENCE = re.compile(rf"(?<=\s)[a-z0-9][\w./-]*:[\w.][\w.-]*(?:{DIGEST})?(?=\s|$)")
PINNED_IMAGE = re.compile(rf"[a-z0-9][\w./-]*:[\w.-]+{DIGEST}")
LOCAL_IMAGES = {"tandemetry:dev"}
FROZEN_HOOK = re.compile(r"[0-9a-f]{40}")
ECOSYSTEMS = {"uv", "github-actions", "docker", "pre-commit"}
COOLDOWN_DAYS = 7
WRITE_GRANTS = {
    ("codeql.yml", "analyze"): {"security-events"},
    ("release.yml", "image"): {"attestations", "id-token", "packages"},
    ("release.yml", "sign"): {"attestations", "id-token", "packages"},
    ("release.yml", "publish"): {"id-token"},
    ("scorecard.yml", "analysis"): {"id-token", "security-events"},
}
SCANNED_LANGUAGES = {"python", "actions"}
SHIPPED_ARCHITECTURES = {"amd64", "arm64"}
GATES = [
    ("ci.yml", "lint"),
    ("ci.yml", "test"),
    ("ci.yml", "audit"),
    ("ci.yml", "image"),
    ("codeql.yml", "analyze"),
    ("release.yml", "image"),
    ("release.yml", "sign"),
]


def workflows() -> dict[str, dict[str, Any]]:
    return {path.name: yaml.safe_load(path.read_text()) for path in sorted(WORKFLOWS.glob("*.yml"))}


def steps() -> list[dict[str, Any]]:
    return [
        step
        for workflow in workflows().values()
        for job in workflow["jobs"].values()
        for step in job.get("steps", [])
    ]


def test_every_action_is_pinned_to_a_commit_with_its_version() -> None:
    uses = [
        line.strip().removeprefix("- ")
        for path in sorted(WORKFLOWS.glob("*.yml"))
        for line in path.read_text().splitlines()
        if "uses:" in line
    ]
    assert uses
    assert all(PINNED_ACTION.fullmatch(line) for line in uses), uses


def test_every_workflow_starts_without_write_permissions() -> None:
    for name, workflow in workflows().items():
        assert "permissions" in workflow, name
        assert set(workflow["permissions"].values()) <= {"read"}, name


def test_only_the_jobs_that_need_a_write_scope_get_one() -> None:
    grants = {
        (name, job_name): {scope for scope, access in permissions.items() if access == "write"}
        for name, workflow in workflows().items()
        for job_name, job in workflow["jobs"].items()
        if (permissions := job.get("permissions"))
    }
    assert {key: scopes for key, scopes in grants.items() if scopes} == WRITE_GRANTS


def test_every_checkout_drops_its_token() -> None:
    checkouts = [step for step in steps() if step.get("uses", "").startswith("actions/checkout@")]
    assert checkouts
    assert all(step.get("with", {}).get("persist-credentials") is False for step in checkouts)


def shell_texts() -> list[str]:
    environments = [
        scope.get("env", {})
        for workflow in workflows().values()
        for scope in [workflow, *workflow["jobs"].values()]
    ] + [step.get("env", {}) for step in steps()]
    values = [str(value) for environment in environments for value in environment.values()]
    return [step["run"] for step in steps() if "run" in step] + values


def docker_run_images() -> set[str]:
    commands = [
        command.split("|")[0]
        for text in shell_texts()
        for line in re.sub(r"\\\n\s*", " ", text).splitlines()
        for command in line.split("docker run ")[1:]
    ]
    return {image for command in commands for image in IMAGE_REFERENCE.findall(f" {command}")}


def test_every_container_tool_ci_runs_is_pinned_by_digest() -> None:
    images = docker_run_images()
    assert HELM_IMAGE in images
    assert images >= LOCAL_IMAGES
    assert all(PINNED_IMAGE.fullmatch(image) for image in images - LOCAL_IMAGES), images
    containers = [
        image
        for workflow in workflows().values()
        for job in workflow["jobs"].values()
        for image in [job.get("container", {}).get("image")]
        + [service.get("image") for service in job.get("services", {}).values()]
        if image
    ]
    assert all(PINNED_IMAGE.fullmatch(image) for image in containers), containers


def job(workflow: str, name: str) -> dict[str, Any]:
    found: dict[str, Any] = workflows()[workflow]["jobs"][name]
    return found


def commands(found: dict[str, Any]) -> str:
    return "\n".join(step.get("run", "") for step in found["steps"])


def test_ci_audits_every_locked_dependency() -> None:
    audit = commands(job("ci.yml", "audit"))
    assert "uv export --quiet --locked --no-emit-project" in audit
    assert "pip-audit" in audit
    assert "--require-hashes" in audit
    assert "--strict" in audit


def test_ci_scans_the_image_of_every_architecture() -> None:
    image = job("ci.yml", "image")
    assert set(image["strategy"]["matrix"]["arch"]) == SHIPPED_ARCHITECTURES
    scan = commands(image)
    assert "aquasec/trivy:" in scan
    assert "--severity HIGH,CRITICAL" in scan
    assert "--exit-code 1" in scan
    assert "{{.Architecture}}" in scan
    assert "ubuntu-24.04-arm" in image["runs-on"]


def test_a_release_pushes_only_the_image_that_passed_the_same_checks_as_ci() -> None:
    checks = [step["run"] for step in job("ci.yml", "image")["steps"] if "run" in step]
    released = [step["run"] for step in job("release.yml", "image")["steps"] if "run" in step]
    assert released[: len(checks)] == checks
    assert not any("docker push" in command for command in released[: len(checks)])
    assert "docker push" in released[-1]
    assert job("release.yml", "image")["runs-on"] == job("ci.yml", "image")["runs-on"]
    matrix = job("release.yml", "image")["strategy"]["matrix"]
    assert set(matrix["arch"]) == SHIPPED_ARCHITECTURES


def attestation(name: str) -> dict[str, Any]:
    (inputs,) = [
        step["with"]
        for step in job("release.yml", name)["steps"]
        if step.get("uses", "").startswith("actions/attest@")
    ]
    result: dict[str, Any] = inputs
    return result


def test_a_release_attests_the_sbom_of_each_architecture_and_the_provenance_of_the_index() -> None:
    sbom, provenance = attestation("image"), attestation("sign")
    assert sbom["sbom-path"] == "sbom.cdx.json"
    assert "sbom-path" not in provenance
    assert sbom["subject-digest"] == "${{ steps.push.outputs.digest }}"
    assert provenance["subject-digest"] == "${{ steps.index.outputs.digest }}"
    assert all(inputs["push-to-registry"] is True for inputs in (sbom, provenance))
    assert job("release.yml", "image")["outputs"] == {
        arch: f"${{{{ steps.push.outputs.{arch} }}}}" for arch in SHIPPED_ARCHITECTURES
    }


def test_ci_the_release_and_the_sbom_use_the_same_trivy() -> None:
    images = {image for image in docker_run_images() if image.startswith("aquasec/trivy:")}
    assert len(images) == 1


def test_pypi_is_published_only_after_the_image_is_signed() -> None:
    assert job("release.yml", "image")["needs"] == "build"
    assert job("release.yml", "sign")["needs"] == "image"
    assert "sign" in job("release.yml", "publish")["needs"]
    assert "cosign sign" in commands(job("release.yml", "sign"))


def test_the_chart_runs_the_released_image_of_the_package_version() -> None:
    version = tomllib.loads(PYPROJECT.read_text())["project"]["version"]
    chart = yaml.safe_load((CHART / "Chart.yaml").read_text())
    values = yaml.safe_load((CHART / "values.yaml").read_text())
    assert chart["appVersion"] == version
    assert values["image"]["repository"] == workflows()["release.yml"]["env"]["IMAGE"]


def test_no_gate_can_be_skipped_or_pass_on_a_failure() -> None:
    for workflow, name in GATES:
        gate = job(workflow, name)
        assert "||" not in commands(gate), name
        for part in [gate, *gate["steps"]]:
            assert not {"if", "continue-on-error"} & set(part), (name, part)


def test_codeql_analyzes_the_code_and_the_workflows_on_every_pull_request() -> None:
    analyze = job("codeql.yml", "analyze")
    assert set(analyze["strategy"]["matrix"]["language"]) == SCANNED_LANGUAGES
    triggers = yaml.load((WORKFLOWS / "codeql.yml").read_text(), Loader=yaml.BaseLoader)["on"]  # noqa: S506
    assert {"pull_request", "push", "schedule"} <= set(triggers)


def test_local_runs_ci_and_the_image_use_the_same_uv() -> None:
    required = tomllib.loads(PYPROJECT.read_text())["tool"]["uv"]["required-version"]
    uv_images = [
        image
        for image in dockerfile_images(ROOT / "Dockerfile")[0]
        if image.startswith("ghcr.io/astral-sh/uv:")
    ]
    assert required.startswith("==")
    assert [image.split(":")[1].split("@")[0] for image in uv_images] == [required[2:]]
    setups = [step for step in steps() if step.get("uses", "").startswith("astral-sh/setup-uv@")]
    assert setups
    assert all("version" not in step.get("with", {}) for step in setups)


def test_pre_commit_hooks_are_frozen_to_a_commit() -> None:
    remote = [
        repo for repo in yaml.safe_load(PRE_COMMIT.read_text())["repos"] if repo["repo"] != "local"
    ]
    assert remote
    assert all(FROZEN_HOOK.fullmatch(repo["rev"]) for repo in remote), remote
    lines = [line for line in PRE_COMMIT.read_text().splitlines() if "rev:" in line]
    assert all(re.search(r"  # frozen: v\d+\.\d+\.\d+$", line) for line in lines), lines


def dockerfile_images(path: Path) -> tuple[list[str], set[str]]:
    pulled: list[str] = []
    stages: set[str] = set()
    for line in path.read_text().splitlines():
        if line.startswith("FROM "):
            image, *alias = line.removeprefix("FROM ").split(" AS ")
            if image not in stages:
                pulled.append(image)
            stages.update(alias)
    return pulled, stages


def test_every_dockerfile_pulls_only_images_pinned_by_digest() -> None:
    for path in DOCKERFILES:
        pulled, stages = dockerfile_images(path)
        text = path.read_text()
        assert pulled, path
        assert all(PINNED_IMAGE.fullmatch(image) for image in pulled), (path, pulled)
        assert set(re.findall(r"--from=(\S+)", text)) <= stages, path
        assert not text.startswith("# syntax="), path


def test_dependabot_updates_every_ecosystem_and_every_dockerfile() -> None:
    updates = yaml.safe_load(DEPENDABOT.read_text())["updates"]
    assert {update["package-ecosystem"] for update in updates} == ECOSYSTEMS
    assert all(update["cooldown"]["default-days"] == COOLDOWN_DAYS for update in updates)
    (docker,) = [update for update in updates if update["package-ecosystem"] == "docker"]
    watched = {ROOT / directory.lstrip("/") for directory in docker["directories"]}
    assert watched == {path.parent for path in DOCKERFILES}


def test_the_parallel_parts_together_run_every_test_once() -> None:
    job = workflows()["ci.yml"]["jobs"]["test"]
    assert job["steps"][-1]["run"] == "uv run pytest ${{ matrix.paths }}"
    parts = {part["part"]: part["paths"].split() for part in job["strategy"]["matrix"]["include"]}
    everything, *ignored = parts.pop("rest")
    named = [path for paths in parts.values() for path in paths]
    assert everything == "tests"
    assert sorted(ignored) == sorted(f"--ignore={path}" for path in named)
    assert all((ROOT / path).is_dir() for path in named)


def test_the_required_check_passes_only_when_every_lint_and_test_job_succeeded() -> None:
    jobs = workflows()["ci.yml"]["jobs"]
    gate = jobs["lint-type-test"]
    (step,) = gate["steps"]
    assert gate["if"] == "always()"
    assert gate["needs"] == ["lint", "test"]
    assert step["env"]["RESULTS"] == "${{ join(needs.*.result, ' ') }}"
    assert step["run"] == 'test "$RESULTS" = "success success"'
