# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The check shared by the test_user_text*.py modules: no text an operator reads cites the spec.

Not a test module: ``references()`` finds the lines that cite a requirement, a design section or a
decision, and ``_config()`` builds the configurations the rendered checks use.
"""

from __future__ import annotations

import copy
import re
from typing import Any

from dsql_fallback_replicator.config.model import ReplicatorConfig

from .conftest import _MINIMAL

# A section number: 8-6, 17-11-3, 20-6a, 20-13~15. No part starts with 0 (so "[0-9]" is not one),
# and it stands alone: not inside a date, a UUID layout (8-4-4-4-12), a version or a longer number.
_NUMBER = r"(?<![\w.:~-])[1-9]\d?-[1-9]\d?(?:-[1-9]\d?)?[a-z]?(?:~[1-9]\d?)?(?![-\w~]|[.:]\d)"
SPEC_REFERENCE = re.compile(
    r"(?i:\brequirements?)\s+\d"                  # requirement 8-12, Requirement 19-9:, requirements 1-9
    r"|§"                                         # design §18.1
    r"|(?i:\b(?:design|decision)\s+D?\d)"         # design D21, decision D21
    r"|(?i:\btasks?\s+\d)"                        # task 15.2, tasks 12
    r"|\bD\d{1,3}\b"                              # (D17), (see D17), per D17., (20-19; D17)
    rf"|(?:[(\[;,]|\bsee)\s*{_NUMBER}"             # (20-19), [20-19], (1-9, 20-3), ; 20-19, see 20-19.
    rf"|\([^()]*?{_NUMBER}[^()]*\)"                # (20-19 and 20-17), (cf. 20-19)
)


def references(text: str) -> list[str]:
    """The lines of ``text`` that cite the spec."""
    return [line for line in text.splitlines() if SPEC_REFERENCE.search(line)]


def _config(engine: str, platform: str = "aurora", iam: bool = False, **sections: Any) -> ReplicatorConfig:
    data = copy.deepcopy(_MINIMAL)
    data["target"]["engine"] = engine
    data["target"]["platform"] = platform
    if platform == "rds":
        data["target"]["host"] = "app.c1a2b3.ap-northeast-2.rds.amazonaws.com"
    if iam:
        data["target"]["credentials"] = {"iam_auth": True, "username": "dfr_run"}
    data["source"]["database_role"] = "dfr_reader"
    data["observability"] = {"sns_topic_arn": "arn:aws:sns:ap-northeast-2:111122223333:dfr-alerts"}
    for name, values in sections.items():
        data.setdefault(name, {}).update(values)
    return ReplicatorConfig.model_validate(data)
