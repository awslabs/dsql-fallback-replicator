# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""systemd notification protocol (``sd_notify``) without a dependency.

``Type=notify`` units learn that ``run`` is ready (READY=1) and that its main loop is alive
(WATCHDOG=1, requirement 8-15). Outside systemd ``NOTIFY_SOCKET`` is unset and nothing is sent.
Failures never affect replication (8-16).
"""

from __future__ import annotations

import os
import socket


def sd_notify(message: str) -> bool:
    address = os.environ.get("NOTIFY_SOCKET")
    if not address:
        return False
    if address.startswith("@"):
        address = "\0" + address[1:]   # abstract namespace
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            sock.connect(address)
            sock.sendall(message.encode("utf-8"))
        return True
    except OSError:
        return False
