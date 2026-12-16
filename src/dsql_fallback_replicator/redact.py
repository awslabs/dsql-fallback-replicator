# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Mask secrets before text reaches logs, error messages or command output (15-3).

Masking errs on the side of hiding too much: a masked non-secret costs a little
readability, a leaked secret costs a credential rotation.

Two ways: the patterns find a secret by the words around it (``password=``, a URL's userinfo,
a presigned token), and ``remember`` masks a known value wherever it appears. The patterns
alone stop at a space or ``;`` inside an unquoted password and do not know every variable
name ``password_env`` may use; the target password a process resolved is masked by value.
"""

from __future__ import annotations

import json
import re
import threading

MASK = "***"

# Shorter values are not masked by value: they would hide ordinary words. The patterns still apply.
MIN_REMEMBERED = 8
# A rotated secret adds its new value; the oldest ones go first.
_MAX_REMEMBERED = 32
_order: list[str] = []                  # oldest first; changed under _lock
_remembered: tuple[str, ...] = ()       # the same, longest first; replaced whole, so redact() needs no lock
_lock = threading.Lock()

# Key names whose values are masked (not a credential).
_SECRET_KEYS = (  # nosec B105
    r"password|passwd|pwd|secret|secretstring|secret_access_key|aws_secret_access_key|session_token"
    r"|aws_session_token|token"
)

_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    # URL userinfo: scheme://user:password@host
    (
        re.compile(r"(?P<pre>[A-Za-z][A-Za-z0-9+.-]*://[^\s:/@]+:)[^\s@/]+(?=@)"),
        rf"\g<pre>{MASK}",
    ),
    # Quoted values in JSON, YAML or Python reprs: "password": "...", 'SecretString': '...'
    (
        re.compile(
            rf"(?i)(?P<key>[\"']?(?:{_SECRET_KEYS})[\"']?\s*[:=]\s*)"
            r"(?P<q>[\"'])(?:\\.|(?!(?P=q)).)*(?P=q)"
        ),
        rf"\g<key>\g<q>{MASK}\g<q>",
    ),
    # Unquoted key=value, as in libpq conninfo strings (password=hunter2) and environment
    # assignments (DFR_TARGET_PASSWORD=hunter2, AWS_SECRET_ACCESS_KEY=..., the environment file's lines)
    (
        re.compile(r"(?i)\b(?P<key>(?:\w*_)?(?:password|passwd|pwd|token|secret|secret_access_key|secret_key))"
                   r"\s*=\s*(?![\"'])[^\s;&,]+"),
        rf"\g<key>={MASK}",
    ),
    # Unquoted YAML-style "password: hunter2". MySQL's "(using password: YES)" is not a secret.
    (
        re.compile(r"(?i)\b(?P<key>password|passwd|pwd)\s*:\s*(?![\"'])(?!(?:YES|NO)\b)[^\s,;)]+"),
        rf"\g<key>: {MASK}",
    ),
    # SigV4 presigned query strings: IAM database and DSQL authentication tokens
    (
        re.compile(r"(?i)(?P<key>X-Amz-(?:Signature|Security-Token|Credential))=[^&\s\"']+"),
        rf"\g<key>={MASK}",
    ),
    # AWS access key IDs
    (
        re.compile(r"\b(?P<prefix>AKIA|ASIA)[A-Z0-9]{16}\b"),
        r"\g<prefix>****************",
    ),
)


def remember(secret: str) -> None:
    """Mask ``secret`` wherever it appears from now on in this process, also as JSON and Python
    write it inside quotes (an exception's repr, a log field). For passwords: an IAM token
    changes with every connection and the patterns already mask it."""
    if len(secret) < MIN_REMEMBERED:
        return
    global _remembered
    forms = sorted({secret, json.dumps(secret, ensure_ascii=False)[1:-1], repr(secret)[1:-1]})
    with _lock:
        _order[:] = [value for value in _order if value not in forms] + forms
        del _order[:-_MAX_REMEMBERED]
        _remembered = tuple(sorted(_order, key=len, reverse=True))


def forget_all() -> None:
    """Tests: start from no remembered values."""
    global _remembered
    with _lock:
        _order.clear()
        _remembered = ()


def redact(text: str) -> str:
    """Return ``text`` with remembered values and known secret shapes replaced by a mask."""
    for value in _remembered:
        if value in text:
            text = text.replace(value, MASK)
    for pattern, replacement in _PATTERNS:
        text = pattern.sub(replacement, text)
    return text
