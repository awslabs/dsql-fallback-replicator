# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""CA bundles shipped with the replicator, so that server certificates are verified by default.

- ``rds-global-bundle.pem``: the Amazon RDS global bundle, the root CAs of RDS and Aurora in every
  commercial Region (their certificates are not signed by a public CA). Source:
  https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem, downloaded 2026-11-08,
  sha256 90a6f1a7978a1b1b096dca6c57511ca48d3b8cf052f8e704baf358f34ea2f21b.
- ``amazon-trust-roots.pem``: Amazon Root CA 1 to 4 and Starfield Services Root CA G2. Aurora DSQL
  endpoints chain to Amazon Root CA 1. Source: https://www.amazontrust.com/repository/, downloaded
  2026-11-08, sha256 dfaa39c0350288ded35812f7b80f76c4a422b97ecc04c4ac84e325bec528b1b8.

``target.tls_ca_file`` and ``source.tls_ca_file`` replace them (AWS GovCloud or China Regions, a
newer bundle).
"""

from __future__ import annotations

from importlib.resources import files

RDS_BUNDLE = "rds-global-bundle.pem"
AMAZON_TRUST_ROOTS = "amazon-trust-roots.pem"


def path(name: str) -> str:
    return str(files(__name__) / name)
