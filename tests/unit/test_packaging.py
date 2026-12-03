# SPDX-FileCopyrightText: 2024 Red Hat, Inc
#
# SPDX-License-Identifier: GPL-2.0-or-later

"""Checks on the project's own packaging metadata."""

import configparser
import re

try:
    import tomllib
except ImportError:  # pragma: no cover
    import tomli as tomllib  # type: ignore


def _pika_floor(root):
    """The lowest pika release pyproject.toml claims to support."""
    pyproject = tomllib.loads((root / "pyproject.toml").read_text())
    spec = pyproject["tool"]["poetry"]["dependencies"]["pika"]
    match = re.search(r">=\s*([0-9][0-9a-zA-Z.\-]*)", spec)
    assert match, f"no lower bound in the pika requirement {spec!r}"
    return match.group(1)


def _pika_oldest_pin(root):
    """The pika release the pika-oldest tox environment installs."""
    tox = configparser.ConfigParser(interpolation=None)
    tox.read_string((root / "tox.ini").read_text())
    commands = tox["testenv:pika-oldest"]["commands_pre"]
    match = re.search(r"pika==([0-9][0-9a-zA-Z.\-]*)", commands)
    assert match, f"the pika-oldest environment does not pin pika:\n{commands}"
    return match.group(1)


def test_pika_oldest_env_matches_the_declared_floor(pytestconfig):
    """The pika-oldest environment must install exactly the floor we advertise.

    The lock file always resolves the newest pika, so that environment is the only
    thing standing behind the lower bound. If the two drift, the bound becomes a
    claim nothing checks.
    """
    root = pytestconfig.rootpath
    assert _pika_oldest_pin(root) == _pika_floor(root)
