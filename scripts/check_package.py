#!/usr/bin/env python3
"""Build the wheel, install it in a clean environment, and check its contents and metadata."""

import argparse
import email.parser
import importlib
import importlib.metadata
import importlib.resources
import os
import shutil
import subprocess
import sys
import tempfile
import tomllib
import zipfile
from collections.abc import Mapping
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = "snuba_sdk"
DISTRIBUTION = "snuba-sdk"
UV_ENV = {key: value for key, value in os.environ.items() if key != "VIRTUAL_ENV"}
BUMP_FILES = ("pyproject.toml", "uv.lock", "README.md", "LICENSE.md", "scripts")


class PackageCheckError(Exception):
    pass


def project_table(pyproject: Path) -> dict[str, object]:
    document: Mapping[str, object] = tomllib.loads(pyproject.read_text())
    project = document.get("project")
    if not isinstance(project, dict):
        raise PackageCheckError(f"{pyproject}: [project] is not a table")
    return {str(key): value for key, value in project.items()}


def project_string(project: dict[str, object], key: str) -> str:
    value = project.get(key)
    if not isinstance(value, str):
        raise PackageCheckError(f"pyproject.toml: project.{key} is not a string")
    return value


def locked_version(lock: Path) -> str:
    document: Mapping[str, object] = tomllib.loads(lock.read_text())
    packages = document.get("package")
    if not isinstance(packages, list):
        raise PackageCheckError(f"{lock}: no package entries")
    for package in packages:
        if isinstance(package, dict) and package.get("name") == DISTRIBUTION:
            return str(package.get("version"))
    raise PackageCheckError(f"{lock}: no {DISTRIBUTION} package entry")


def expected_wheel_files() -> set[str]:
    tracked = subprocess.run(
        ["git", "ls-files", "--", PACKAGE],
        cwd=ROOT,
        check=True,
        env=UV_ENV,
        capture_output=True,
        text=True,
    ).stdout.split()
    return {path for path in tracked if path.endswith((".py", "py.typed"))}


def check_wheel(wheel: Path, project: dict[str, object]) -> None:
    with zipfile.ZipFile(wheel) as archive:
        names = set(archive.namelist())
        metadata_name = next(n for n in names if n.endswith(".dist-info/METADATA"))
        metadata = email.parser.Parser().parsestr(archive.read(metadata_name).decode())

    missing = expected_wheel_files() - names
    if missing:
        raise PackageCheckError(f"wheel is missing {sorted(missing)}")

    expected = {
        "Name": project_string(project, "name"),
        "Version": project_string(project, "version"),
        "License-Expression": project_string(project, "license"),
        "Requires-Python": project_string(project, "requires-python"),
    }
    for field, value in expected.items():
        if metadata[field] != value:
            raise PackageCheckError(
                f"METADATA {field} is {metadata[field]!r}, expected {value!r}"
            )
    if "LICENSE.md" not in (metadata.get_all("License-File") or []):
        raise PackageCheckError("METADATA has no License-File: LICENSE.md")
    if not wheel.name.endswith("-py3-none-any.whl"):
        raise PackageCheckError(f"{wheel.name} is not a py3-none-any wheel")


def check_install(wheel: Path, work: Path) -> None:
    venv = work / "venv"
    subprocess.run(["uv", "venv", "--quiet", str(venv)], check=True, env=UV_ENV)
    python = venv / "bin" / "python"
    subprocess.run(
        ["uv", "pip", "install", "--quiet", "--python", str(python), str(wheel)],
        check=True,
        env=UV_ENV,
    )
    subprocess.run(
        [str(python), "-I", str(Path(__file__).resolve()), "verify-installed"],
        cwd=work,
        check=True,
        env=UV_ENV,
    )


def verify_installed() -> None:
    package = importlib.import_module(PACKAGE)
    if package.__file__ is None:
        raise PackageCheckError(f"{PACKAGE} has no __file__")
    location = Path(package.__file__).resolve()
    if ROOT in location.parents:
        raise PackageCheckError(f"{PACKAGE} imported from the checkout: {location}")
    if not importlib.resources.files(PACKAGE).joinpath("py.typed").is_file():
        raise PackageCheckError("installed package has no py.typed")
    for module in ("snuba_sdk.mql.mql", "snuba_sdk.legacy", "snuba_sdk.request"):
        importlib.import_module(module)
    print(f"{DISTRIBUTION} {importlib.metadata.version(DISTRIBUTION)} at {location}")


def check_version_bump(work: Path, old_version: str) -> None:
    copy = work / "bump"
    copy.mkdir()
    for name in BUMP_FILES:
        source = ROOT / name
        if source.is_dir():
            shutil.copytree(source, copy / name)
        else:
            shutil.copy2(source, copy / name)
    new_version = "99.0.0"
    subprocess.run(
        ["sh", "scripts/bump-version.sh", old_version, new_version],
        cwd=copy,
        check=True,
        env=UV_ENV,
    )
    project_version = project_string(project_table(copy / "pyproject.toml"), "version")
    lock_version = locked_version(copy / "uv.lock")
    if (project_version, lock_version) != (new_version, new_version):
        raise PackageCheckError(
            f"bump-version.sh set pyproject.toml to {project_version} and uv.lock to {lock_version}, expected {new_version}"
        )


def check() -> None:
    project = project_table(ROOT / "pyproject.toml")
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        subprocess.run(
            ["uv", "build", "--wheel", "--quiet", "--out-dir", str(work / "dist")],
            cwd=ROOT,
            check=True,
            env=UV_ENV,
        )
        wheels = list((work / "dist").glob("*.whl"))
        if len(wheels) != 1:
            raise PackageCheckError(f"expected one wheel, built {wheels}")
        check_wheel(wheels[0], project)
        check_install(wheels[0], work)
        check_version_bump(work, project_string(project, "version"))
    print("package checks passed")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command", nargs="?", choices=["check", "verify-installed"], default="check"
    )
    args = parser.parse_args()
    try:
        if args.command == "verify-installed":
            verify_installed()
        else:
            check()
    except PackageCheckError as e:
        sys.exit(f"error: {e}")


if __name__ == "__main__":
    main()
