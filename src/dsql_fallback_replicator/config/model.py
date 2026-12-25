# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Configuration model.

This module is the single source of truth for every setting, its default and its
documentation. ``configure --example`` renders the example file from it, so the
documentation cannot drift from the code.

Rules (requirements 1-3, 1.1.1):
- At most six required inputs. Everything else has a conservative default.
- Unknown keys are rejected, so a typo never silently falls back to a default.
- Models are frozen: worker threads share one immutable configuration.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import date, datetime, timezone
from typing import Annotated, Any, Literal, Optional

from pydantic import (AliasChoices, BaseModel, BeforeValidator, ConfigDict, Field, PrivateAttr, field_validator,
                      model_validator)

MiB = 1024 * 1024
GiB = 1024 * MiB

_KINESIS_ARN = re.compile(
    r"^arn:aws[a-z-]*:kinesis:(?P<region>[a-z0-9-]+):(?P<account>\d{12}):stream/(?P<name>[A-Za-z0-9_.-]{1,128})$"
)
# The name part in the characters Secrets Manager allows (and the ! of an RDS-managed secret,
# rds!cluster-…): the ARN reaches the clone script's policy files and the host's commands, so no
# shell or JSON character gets in. Matched whole (fullmatch): $ would also match before a newline.
SECRET_NAME = r"[A-Za-z0-9/_+=.@!-]+"
SECRET_PREFIX = r"arn:aws[a-z-]*:secretsmanager:[a-z0-9-]+:[0-9]{12}:secret:"
_SECRET_ARN = re.compile(SECRET_PREFIX + SECRET_NAME)
# The six characters Secrets Manager adds to a secret's name in its full ARN (name-AbCdEf).
_SECRET_SUFFIX = re.compile(r"-[A-Za-z0-9]{6}$")
_SNS_ARN = re.compile(r"^arn:aws[a-z-]*:sns:(?P<region>[a-z0-9-]+):\d{12}:[A-Za-z0-9_-]{1,256}(\.fifo)?$")
# The Region part of an RDS endpoint name: <id>.<cluster-|cluster-ro-|><hash>.<region>.rds.amazonaws.com[.cn].
_RDS_ENDPOINT_REGION = re.compile(r"\.(?P<region>[a-z]{2}(?:-[a-z]+)+-\d+)\.rds\.amazonaws\.com(?:\.cn)?\.?$")
# A portable environment variable name (POSIX: capitals, digits and _, not starting with a digit).
_ENV_NAME = re.compile(r"[A-Z_][A-Z0-9_]*")
_LOOPBACK = frozenset({"127.0.0.1", "::1", "localhost"})
# Written into SQL statements and shell scripts that setup prints, so they are plain names.
_CLUSTER_ID = re.compile(r"[a-z0-9]{1,63}")
_PLAIN_IDENT = re.compile(r"[a-z_][a-z0-9_]{0,62}")
_HOST = re.compile(r"[A-Za-z0-9.:-]{1,253}")
# An RDS cluster or instance identifier (the same rule as configure's interview): 1-63 letters,
# digits and hyphens, a letter first, no two hyphens in a row, none at the end.
RDS_IDENTIFIER = re.compile(r"^[a-zA-Z](?!.*--)[a-zA-Z0-9-]{0,62}(?<!-)$")
# The access script's record (target.access): an ingress rule's and a security group's ids.
_RULE_ID = re.compile(r"^sgr-[0-9a-f]{8,17}$")
_GROUP_ID = re.compile(r"^sg-[0-9a-f]{8,17}$")


def rds_endpoint(host: str) -> bool:
    """``host`` is an RDS endpoint name (``….rds.amazonaws.com``, or ``.rds.amazonaws.com.cn`` in
    China), not a DNS alias or an address: the name holds the database's identifier, which
    target.existing names (batch F, NC-04). Here, not in runnable, as model imports no cli code."""
    name = host.lower().rstrip(".")
    return name.endswith(".rds.amazonaws.com") or name.endswith(".rds.amazonaws.com.cn")


class _Section(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


_DOLLAR_QUOTE = re.compile(r"\$\w*\$")


def expression_problem(expression: str) -> Optional[str]:
    """What would let a mapping.column_expressions entry reach beyond one SQL expression around the
    bound value: a statement separator, a comment that hides the rest of the statement, a quote
    or parenthesis left open, {value} inside a string, or text the two engines quote differently
    (backslashes, PostgreSQL dollar quotes, line breaks). None when it has none of them."""
    if "\\" in expression:
        return "a backslash (MySQL and PostgreSQL read it differently inside strings)"
    if "\n" in expression or "\r" in expression:
        return "a line break"
    if _DOLLAR_QUOTE.search(expression):
        return "a dollar quote ($$)"
    quote: Optional[str] = None
    depth = i = 0
    while i < len(expression):
        ch = expression[i]
        if quote is not None:
            if expression.startswith("{value}", i):
                return "{value} inside quotes"
            if ch == quote:
                if expression[i + 1:i + 2] == quote:      # a doubled quote stays inside
                    i += 2
                    continue
                quote = None
        elif ch in "'\"`":
            quote = ch
        elif ch == ";":
            return "';'"
        elif expression.startswith(("--", "/*", "*/"), i):
            return "a comment"
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth < 0:
                return "a ')' without its '('"
        i += 1
    if quote is not None:
        return f"an unclosed {quote}"
    return "an unclosed '('" if depth else None


def _check_table_key(key: str) -> str:
    schema, dot, table = key.partition(".")
    if not dot or not schema or not table:
        raise ValueError(f"'{key}' must be written as schema.table")
    return key


# --------------------------------------------------------------------------- source


class SourceConfig(_Section):
    """Aurora DSQL side: the cluster, its CDC stream and the Kinesis stream it writes to."""

    cluster_id: str = Field(min_length=1, description="Aurora DSQL cluster identifier.")
    cdc_stream_id: Optional[str] = Field(
        default=None,
        min_length=1,
        description="DSQL CDC stream identifier. Leave it out: init finds the CDC stream of cluster_id that "
        "delivers to kinesis_stream_arn (dsql:ListStreams) and records it; the replicator uses the one recorded.",
    )
    kinesis_stream_arn: str = Field(
        description="ARN of the Kinesis data stream the CDC stream delivers to. "
        "The stream must be dedicated to this replicator.",
    )
    region: Optional[str] = Field(
        default=None,
        description="AWS Region of the DSQL cluster, CDC stream and Kinesis stream. "
        "Leave empty to use the Region in kinesis_stream_arn.",
    )
    endpoint: Optional[str] = Field(
        default=None,
        description="DSQL endpoint host. Leave empty to use <cluster_id>.dsql.<region>.on.aws.",
    )
    database_role: str = Field(
        default="dfr_replicator",
        min_length=1,
        description="DSQL database role the replicator and init connect as (IAM authentication). The dedicated role "
        "needs SELECT on the replicated tables, which decides what is replicated, and USAGE and CREATE on "
        "canary_schema. admin also works: it sees every schema (leave the rest out with mapping.exclude_tables) and "
        "the instance role needs dsql:DbConnectAdmin.",
    )
    canary_schema: str = Field(
        default="dfr",
        min_length=1,
        description="DSQL schema of the canary table _dfr_canary. An admin creates it and grants "
        "USAGE and CREATE to database_role; DSQL lets non-admin roles create objects only in such schemas. "
        "Replicators on one DSQL cluster share the canary table: give them all the same one (each takes every "
        "canary change on the cluster as its own).",
    )
    min_retention_hours: int = Field(
        default=168,
        ge=24,
        le=8760,
        description="Kinesis retention below this triggers an init warning (an error with --strict). "
        "Retention is the longest target outage the replicator survives without data loss; keep 168.",
    )
    tls_ca_file: Optional[str] = Field(
        default=None,
        description="CA bundle the DSQL endpoint's certificate is verified against (always verify-full). Leave "
        "empty for the Amazon Trust Services roots shipped with the replicator.",
    )

    @field_validator("cluster_id")
    @classmethod
    def _check_cluster_id(cls, value: str) -> str:
        if not _CLUSTER_ID.fullmatch(value):
            raise ValueError("must be a DSQL cluster identifier: lower-case letters and digits")
        return value

    @field_validator("database_role", "canary_schema")
    @classmethod
    def _check_plain_name(cls, value: str) -> str:
        if not _PLAIN_IDENT.fullmatch(value):
            raise ValueError("must be a plain lower-case name (letters, digits, underscores, not starting with a "
                             "digit): it is written into SQL without quotes")
        return value

    @field_validator("endpoint")
    @classmethod
    def _check_endpoint(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not _HOST.fullmatch(value):
            raise ValueError("must be a host name")
        return value

    @field_validator("kinesis_stream_arn")
    @classmethod
    def _check_kinesis_arn(cls, value: str) -> str:
        if not _KINESIS_ARN.match(value):
            raise ValueError("must look like arn:aws:kinesis:<region>:<account-id>:stream/<name>")
        return value

    @model_validator(mode="after")
    def _check_region(self) -> "SourceConfig":
        arn_region = self._arn_region()
        if self.region is not None and self.region != arn_region:
            raise ValueError(
                f"region '{self.region}' differs from the Region in kinesis_stream_arn ('{arn_region}'); "
                "the DSQL cluster, CDC stream and Kinesis stream must be in the same Region"
            )
        return self

    def _arn_region(self) -> str:
        match = _KINESIS_ARN.match(self.kinesis_stream_arn)
        assert match is not None  # validated above
        return match["region"]

    @property
    def effective_region(self) -> str:
        return self.region or self._arn_region()

    @property
    def account_id(self) -> str:
        """The AWS account of the Kinesis stream, the deployment's own: dfr setup clone makes the
        clone in the stream's account and Region."""
        match = _KINESIS_ARN.match(self.kinesis_stream_arn)
        assert match is not None  # validated above
        return match["account"]

    @property
    def effective_endpoint(self) -> str:
        return self.endpoint or f"{self.cluster_id}.dsql.{self.effective_region}.on.aws"


# --------------------------------------------------------------------------- target


class CredentialsConfig(_Section):
    """How the replicator authenticates to the target. Set exactly one method."""

    secret_arn: Optional[str] = Field(
        default=None,
        description="Secrets Manager secret holding username and password. Recommended: nothing is stored on the "
        "host, and a rotated password is read again without a restart.",
    )
    iam_auth: bool = Field(
        default=False,
        description="Use IAM database authentication. Requires username. "
        "Not yet verified for aurora-mysql; prefer secret_arn there.",
    )
    username: Optional[str] = Field(
        default=None,
        description="Database user for iam_auth or password_env (the variable holds only the password). With "
        "secret_arn the user comes from the secret.",
    )
    password_env: Optional[str] = Field(
        default=None,
        description="For when Secrets Manager is not available: the name of an environment variable holding the "
        "password, in capitals, digits and _ (e.g. DFR_TARGET_PASSWORD), never the password itself. Set it in "
        "/etc/dsql-fallback-replicator/env (owner root, group dfr, mode 0640): the systemd unit and the dfr "
        "wrapper read that file, so the password stays out of this file and off command lines. The replicator "
        "reads it when it starts: after a password change, dfr start restarts it.",
    )

    @field_validator("secret_arn")
    @classmethod
    def _check_secret_arn(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not _SECRET_ARN.fullmatch(value):
            raise ValueError("must look like arn:aws:secretsmanager:<region>:<account-id>:secret:<name>")
        return value

    @field_validator("password_env")
    @classmethod
    def _check_password_env(cls, value: Optional[str]) -> Optional[str]:
        # A password written here by mistake would be printed by "environment variable ... is not set".
        if value is not None and not _ENV_NAME.fullmatch(value):
            raise ValueError("must be the name of an environment variable in capitals, digits and _ (such as "
                             "DFR_TARGET_PASSWORD), not the password; the value given is not shown")
        if value is not None and value.startswith("DFR__"):
            raise ValueError("must not start with DFR__: those variables set configuration values")
        return value

    @model_validator(mode="after")
    def _exactly_one_method(self) -> "CredentialsConfig":
        chosen = [
            name
            for name, enabled in (
                ("secret_arn", self.secret_arn is not None),
                ("iam_auth", self.iam_auth),
                ("password_env", self.password_env is not None),
            )
            if enabled
        ]
        if len(chosen) != 1:
            got = f" (got: {', '.join(chosen)})" if chosen else ""
            raise ValueError(f"set exactly one of secret_arn, iam_auth, password_env{got}")
        method = chosen[0]
        if method == "secret_arn" and self.username is not None:
            raise ValueError("username comes from the secret when secret_arn is set; remove username")
        if method != "secret_arn" and not self.username:
            raise ValueError(f"username is required with {method}")
        return self


class AccessRecord(_Section):
    """What the access script (``./dfr-run access``, batch F) recorded on the host, into
    config.d/50-access.yaml through ``dfr config set --by setup-access``: the database the access
    was granted to, whether the host reached it, and the one ingress rule it added, if any (the
    teardown's AWS part revokes that rule and no other). A reader trusts it only from that file,
    root's (``host_state.access_record``)."""

    database: str = Field(description="The identifier of the database the access was granted to (target.existing).")
    reached: bool = Field(description="Whether the host reached the database's port when the script ended.")
    ingress_rule: Optional[str] = Field(default=None, description="The ingress rule the script added (sgr-…).")
    ingress_group: Optional[str] = Field(default=None, description="The database's security group it is on (sg-…).")
    source_group: Optional[str] = Field(default=None, description="The host's own security group it lets in (sg-…).")
    port: Optional[int] = Field(default=None, ge=1, le=65535, description="The rule's TCP port.")

    @field_validator("database")
    @classmethod
    def _database_is_an_identifier(cls, value: str) -> str:
        if not RDS_IDENTIFIER.fullmatch(value):
            raise ValueError("an RDS identifier (letters, digits, -; it starts with a letter)")
        return value

    @field_validator("ingress_rule")
    @classmethod
    def _rule_id(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not _RULE_ID.fullmatch(value):
            raise ValueError("an ingress rule's id, sgr- and 8 to 17 hexadecimal digits")
        return value

    @field_validator("ingress_group", "source_group")
    @classmethod
    def _group_id(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not _GROUP_ID.fullmatch(value):
            raise ValueError("a security group's id, sg- and 8 to 17 hexadecimal digits")
        return value

    @model_validator(mode="after")
    def _ingress_all_or_none(self) -> "AccessRecord":
        given = [value is not None for value in (self.ingress_rule, self.ingress_group, self.source_group, self.port)]
        if any(given) and not all(given):
            raise ValueError("target.access: ingress_rule, ingress_group, source_group and port are set together")
        return self


class TargetConfig(_Section):
    """The fallback side: the cluster (or RDS instance) that receives the changes and holds the
    _dfr_meta state store."""

    engine: Literal["aurora-postgresql", "aurora-mysql"] = Field(
        description="Target engine family: aurora-postgresql for PostgreSQL, aurora-mysql for MySQL, on Aurora "
        "and on RDS alike (see platform).")
    platform: Literal["aurora", "rds"] = Field(
        default="aurora",
        description="aurora: an Aurora cluster (normally a copy-on-write clone of the original). rds: RDS for "
        "PostgreSQL / MySQL, a single or Multi-AZ instance or a Multi-AZ DB cluster.",
    )
    host: str = Field(
        min_length=1,
        description="Writer endpoint: the cluster endpoint (<name>.cluster-<id>.<region>.rds.amazonaws.com) for "
        "Aurora and Multi-AZ DB clusters, the instance endpoint for RDS instances.",
    )
    clone_of: Optional[str] = Field(
        default=None,
        min_length=1,
        description="The identifier of the original cluster (or RDS instance) the target is cloned from on the "
        "cut over day, such as app: not its endpoint or ARN. setup's cut-over-day commands clone it, with its "
        "subnet group, security groups and instance class. A host whose first name part is this one is refused, "
        "and so is an Aurora instance endpoint with the console's default name (app-instance-1): the replicator "
        "writes only to the clone. Other Aurora instance endpoints of the original are not caught: host must be "
        "the clone's cluster endpoint.",
    )
    existing: Optional[str] = Field(
        default=None,
        description="A database that exists now, which the replicator writes into as it is (no clone): its RDS "
        "cluster or instance identifier. The access script grants the host's access to it; teardown never "
        "deletes or changes it.",
    )
    port: Optional[int] = Field(
        default=None, ge=1, le=65535, description="Leave empty for the engine default (5432 or 3306)."
    )
    database: str = Field(
        default="postgres",
        min_length=1,
        description="aurora-postgresql only: the one database that holds every mapped table and _dfr_meta "
        "(a transaction cannot span databases). Ignored for aurora-mysql.",
    )
    tls: Literal["verify-full", "require", "disable"] = Field(
        default="verify-full",
        description="TLS for target connections. verify-full checks the server certificate and host name; "
        "require only encrypts, so a host on the network path could pose as the target and read the "
        "password (init warns). disable is accepted only for a loopback host (local tests).",
    )
    tls_ca_file: Optional[str] = Field(
        default=None,
        description="CA bundle for verify-full. Leave empty for the Amazon RDS global bundle shipped with the "
        "replicator (Aurora and RDS in commercial Regions); set it for other partitions or a newer bundle.",
    )
    credentials: CredentialsConfig = Field(
        description="The replicator's account, used by every command. Set exactly one of secret_arn, iam_auth, "
        "password_env.")
    admin_credentials: Optional[CredentialsConfig] = Field(
        default=None,
        description="Optional higher-privilege account for init DDL and rollback --apply. "
        "Leave empty to use credentials for everything. Same rule as credentials.",
    )
    access: Optional[AccessRecord] = Field(
        default=None,
        description="The access script's record (config.d/50-access.yaml, written by ./dfr-run access): not a "
        "setting.",
    )

    @field_validator("host")
    @classmethod
    def _reject_reader_endpoint(cls, value: str) -> str:
        if not _HOST.fullmatch(value):
            raise ValueError("must be a host name or an IP address")
        if ".cluster-ro-" in value:
            raise ValueError(
                "is the cluster reader endpoint; use the cluster writer endpoint (.cluster-, not .cluster-ro-)"
            )
        return value

    @field_validator("clone_of")
    @classmethod
    def _clone_of_is_an_identifier(cls, value: Optional[str]) -> Optional[str]:
        # An endpoint or an ARN here would never equal the host's first part: the check below
        # would pass for the original itself.
        if value is not None and not RDS_IDENTIFIER.fullmatch(value):
            raise ValueError("must be the original's cluster (or instance) identifier, such as app, not its endpoint "
                             "or ARN (letters, digits and -, starting with a letter)")
        return value

    @field_validator("existing")
    @classmethod
    def _existing_is_an_identifier(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not RDS_IDENTIFIER.fullmatch(value):
            raise ValueError("an RDS identifier (letters, digits, -; it starts with a letter)")
        return value

    @model_validator(mode="after")
    def _one_of_clone_or_existing(self) -> "TargetConfig":
        if self.existing is not None and self.clone_of is not None:
            raise ValueError("target.existing and target.clone_of are both set: clone_of is for a clone made on the "
                             "cut over day, existing for a database used as it is")
        return self

    @model_validator(mode="after")
    def _existing_names_the_host(self) -> "TargetConfig":
        """With target.existing (batch F, NC-03, NC-04, NC-51): target.host is that database's own
        RDS endpoint, so that the access script, the identity check and the typed name all name
        the database dfr reaches. Nothing changes without it (``.cluster-ro-`` is refused in
        every mode, by the host's own check)."""
        existing = self.existing
        if existing is None:
            return self
        host = self.host.lower()
        if ".cluster-custom-" in host:
            raise ValueError("target.host is a custom endpoint: give the cluster's writer endpoint")
        if ".proxy-" in host:
            raise ValueError("target.host is an RDS Proxy endpoint: give the database's own endpoint")
        if not rds_endpoint(host):
            raise ValueError("target.existing needs target.host to be the database's RDS endpoint: a CNAME or an "
                             "address cannot be checked; for such a host leave target.existing out (runbook, Using it "
                             "as a continuous replica)")
        if self.host_label.lower() != existing.lower():
            raise ValueError(f"target.existing is {existing}, but target.host names {self.host_label}: both name "
                             "one database")
        if self.platform == "aurora" and ".cluster-" not in host:
            raise ValueError("target.platform is aurora, but target.host is an RDS instance's endpoint: set "
                             "target.platform=rds")
        return self

    @model_validator(mode="after")
    def _check_tls(self) -> "TargetConfig":
        if self.tls == "disable" and self.host not in _LOOPBACK:
            raise ValueError("tls: disable is accepted only for a loopback host; Aurora connections must use TLS")
        return self

    @model_validator(mode="after")
    def _not_the_original(self) -> "TargetConfig":
        # The original froze at the cut over, so its row counts match and the same accounts log in:
        # nothing else would stop init and run writing DSQL's changes into the second way back.
        if self.clone_of is not None and self.host_label.lower() == self.clone_of.lower():
            raise ValueError(
                f"host {self.host} is the original cluster {self.clone_of} (clone_of): the replicator writes only to "
                "its clone. Set host to the clone's writer endpoint, or clone_of to the cluster the clone is made from")
        if self.clone_of is not None and self._default_instance_of(self.clone_of):
            raise ValueError(
                f"host {self.host} is an instance of the original cluster {self.clone_of} (clone_of): the replicator "
                "writes only to its clone. Set host to the clone's cluster endpoint "
                "(<clone>.cluster-<id>.<region>.rds.amazonaws.com)")
        return self

    def _default_instance_of(self, cluster: str) -> bool:
        """An Aurora instance endpoint (not a cluster endpoint) named as the console names a
        cluster's instances: <cluster>-instance-<n>. Nothing else is guessed: a clone's own
        names can start with the original's."""
        if self.platform != "aurora" or ".cluster-" in self.host.lower():
            return False
        return re.fullmatch(re.escape(cluster.lower()) + r"-instance-[0-9]+", self.host_label.lower()) is not None

    def noun(self) -> str:
        """How a screen names the target: ``the clone`` with clone_of, the database's identifier
        with existing (batch F, NC-33), ``the target`` otherwise."""
        if self.clone_of is not None:
            return "the clone"
        return self.existing if self.existing is not None else "the target"

    def place(self, *, region: bool = False) -> str:
        """Where the target's changes go, as the screens name it (re-test P-6): ``the clone <id> of
        <original>`` with clone_of and an RDS endpoint (the id is its first name part), ``the
        database <id>`` with existing (a bare id ``dsql`` would read as DSQL), else the host (a
        CNAME or an address names no identifier). ``region``: a name with the Region its endpoint
        holds (``… in us-east-1``), as the migration question says it: the endpoint it replaced
        said it (the review of re-test batch 8, S1); a host says it itself."""
        if self.clone_of is not None and rds_endpoint(self.host):
            name = f"the clone {self.host_label} of {self.clone_of}"
        elif self.existing is not None:
            name = f"the database {self.existing}"
        else:
            return self.host
        return f"{name} in {self.rds_region}" if region and self.rds_region else name

    @property
    def host_label(self) -> str:
        """The first part of the host name: the cluster or instance identifier of an RDS endpoint."""
        return self.host.split(".", 1)[0]

    @property
    def rds_region(self) -> Optional[str]:
        """The Region an RDS endpoint name holds (``app.cluster-c1a2.ap-northeast-2.rds.amazonaws.com``),
        None for another name (an address, a DNS alias)."""
        match = _RDS_ENDPOINT_REGION.search(self.host.lower())
        return match["region"] if match else None

    @property
    def effective_port(self) -> int:
        if self.port is not None:
            return self.port
        return 5432 if self.engine == "aurora-postgresql" else 3306


# --------------------------------------------------------------------------- mapping and baseline


class MappingConfig(_Section):
    """Overrides for the table mapping derived from the DSQL and target catalogs."""

    table_overrides: dict[str, str] = Field(
        default_factory=dict,
        description='DSQL "schema.table" -> target table when names differ, e.g. {"public.orders": "sales.orders"}.',
    )
    column_overrides: dict[str, dict[str, str]] = Field(
        default_factory=dict,
        description='Per target table, {target column: DSQL column} when column names differ.',
    )
    column_expressions: dict[str, dict[str, str]] = Field(
        default_factory=dict,
        description='Per target table, {target column: SQL expression} applied to the value before it is '
        'written. Write {value} where the value goes, e.g. {"app.events": {"took": "SEC_TO_TIME({value} / 1000000)"}}. '
        "Use only for type pairs the replicator cannot convert by itself. It is SQL the service runs on the target: "
        "one expression, without comments, ';' or {value} in quotes.",
    )
    include_schemas: list[str] = Field(
        default_factory=list,
        description="DSQL schemas to replicate, e.g. [ecommerce]. Tables of other schemas are excluded, as if "
        "exclude_tables named them. Empty (the default): every schema.",
    )
    exclude_tables: list[str] = Field(
        default_factory=list,
        description='DSQL "schema.table" names that are intentionally not replicated, one exact name each '
        '(no patterns). init warns about a name DSQL does not have.',
    )
    exclude_columns: dict[str, list[str]] = Field(
        default_factory=dict,
        description='Per DSQL "schema.table", DSQL columns that are intentionally not replicated (the target has '
        'no such column; their values are lost on rollback). Any other DSQL column without a target column '
        'keeps status DEGRADED (columns_not_replicated) and blocks rollback.',
    )
    on_infeasible: Literal["fail", "exclude-table"] = Field(
        default="fail",
        description="What to do when a table becomes impossible to replicate while running. "
        "Keep fail unless losing that table on rollback is acceptable.",
    )
    on_unknown_column: Literal["ignore", "fail", "dlq"] = Field(
        default="ignore",
        description="What to do with a column that exists in DSQL but not in the target.",
    )

    @field_validator("table_overrides")
    @classmethod
    def _check_override_keys(cls, value: dict[str, str]) -> dict[str, str]:
        for key, target in value.items():
            _check_table_key(key)
            _check_table_key(target)
        return value

    @field_validator("column_overrides")
    @classmethod
    def _check_column_override_keys(cls, value: dict[str, dict[str, str]]) -> dict[str, dict[str, str]]:
        for key in value:
            _check_table_key(key)
        return value

    @field_validator("column_expressions")
    @classmethod
    def _check_expressions(cls, value: dict[str, dict[str, str]]) -> dict[str, dict[str, str]]:
        for key, columns in value.items():
            _check_table_key(key)
            for column, expression in columns.items():
                if expression.count("{value}") != 1:
                    raise ValueError(f"{key}.{column}: the expression must contain {{value}} exactly once")
                problem = expression_problem(expression)
                if problem:
                    raise ValueError(f"{key}.{column}: the expression must be one SQL expression around {{value}}; "
                                     f"it has {problem}")
        return value

    @field_validator("exclude_columns")
    @classmethod
    def _check_excluded_columns(cls, value: dict[str, list[str]]) -> dict[str, list[str]]:
        for key in value:
            _check_table_key(key)
        return value

    @field_validator("exclude_tables")
    @classmethod
    def _check_excluded(cls, value: list[str]) -> list[str]:
        for key in value:
            _check_table_key(key)
        return value


# baseline.cutover_at as a person or a file gives it (the 2026-12-09 CLI benchmark, rank 4): dfr's
# own absolute form (2026-12-03 04:59 UTC, seconds allowed) or ISO 8601 with Z or an offset, and the
# datetime a YAML timestamp loads as. Never a number: pydantic read 20261209 as seconds since 1970
# (1970-08-23 12:06:49 UTC), which passed the declared_trim_horizon guard and replayed every record
# since the stream was created. Never a relative or a today-only form (5m ago, 04:59 UTC): the time
# would depend on when the file is read. GNU date and systemd.time take epoch seconds only as @N.
_DISPLAY_TIME = re.compile(r"(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}(?::\d{2})?) UTC", re.IGNORECASE)
_ISO_TIME = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})", re.IGNORECASE)
_NO_ZONE = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?", re.IGNORECASE)
_DATE_ONLY = re.compile(r"\d{4}-\d{2}-\d{2}")
_TIME_ONLY = re.compile(r"\d{1,2}:\d{2}(?::\d{2})?(?: ?(?:UTC|Z))?", re.IGNORECASE)
_NUMBER = re.compile(r"@?[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?", re.IGNORECASE)
# Its pieces, each read to tell a real date and time from one with a day or an hour out of range.
_PARTS = re.compile(r"(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?", re.IGNORECASE)
_OFFSET = re.compile(r"[+-](\d{2}):?(\d{2})$")
CUTOVER_EXAMPLE = "2026-12-03 04:59 UTC"
# The same moment in ISO 8601, where a file or a script takes ISO (timeinput.ISO_EXAMPLE is this one:
# timeinput reads this module, so the constant lives here; the review of batch D, D-C6).
ISO_EXAMPLE = "2026-12-03T04:59:00Z"
CUTOVER_HINT = f"give a date and a time, e.g. {CUTOVER_EXAMPLE}"
# A time without its timezone names the value and says what is missing, with the one example (it
# said "must include a timezone, e.g. 2026-11-01T09:00:00Z", next to another example: the review
# of the safety batch, W10).
NO_TIMEZONE = "has no timezone"
ZONE_HINT = f"add one, e.g. {CUTOVER_EXAMPLE}"
# A day or an hour out of range, in either form (pydantic's own words were "unexpected extra
# characters" for 25:00).
NOT_REAL = "is not a real date and time"


def cutover_hint(refusal: str) -> str:
    """What to do about a refused cut over time (``cutover_refusal``'s text): add the timezone, or
    give a date and a time."""
    return ZONE_HINT if refusal.endswith(f" {NO_TIMEZONE}") else CUTOVER_HINT


def _real(text: str) -> bool:
    """Whether the date and time ``text`` begins with exist (no 2026-02-30, no 25:00), and its
    offset, when it ends in one, is under a day."""
    found = _PARTS.match(text)
    if found is None:
        return False
    try:
        datetime(*(int(part) for part in found.groups(default="0")))
    except ValueError:
        return False
    offset = _OFFSET.search(text)
    return offset is None or (int(offset.group(1)) < 24 and int(offset.group(2)) < 60)


def time_reason(text: str) -> Optional[str]:
    """Why ``text`` (stripped, not empty) is no time dfr reads, without the text itself (``is a
    number, not a time``, ``has no timezone``), or None. ``cutover_refusal`` puts the value before
    it; ``timeinput.moment`` the option and the value as typed (batch D, other10)."""
    if _NUMBER.fullmatch(text):
        return "is a number, not a time"
    if _DISPLAY_TIME.fullmatch(text) or _ISO_TIME.fullmatch(text):
        return None if _real(text) else NOT_REAL
    if _NO_ZONE.fullmatch(text):
        return NO_TIMEZONE
    if _DATE_ONLY.fullmatch(text):
        return "is a date without a time"
    if _TIME_ONLY.fullmatch(text):
        return "has no date"
    return "is not a time dfr reads"


def cutover_refusal(value: Any) -> Optional[str]:
    """Why ``value`` is no cut over time dfr takes (``20261209 is a number, not a time``), or None.
    A datetime (a YAML timestamp, a caller's) is judged after it: by its timezone."""
    if value is None or isinstance(value, datetime):
        return None
    shown = " ".join(str(value).split())[:40] if not isinstance(value, bool) else str(value).lower()
    if isinstance(value, bool):
        return f"{shown} is not a time"
    if isinstance(value, (int, float)):
        return f"{shown} is a number, not a time"
    if isinstance(value, date):
        return f"{shown} is a date without a time"
    if not isinstance(value, str):
        return f"{shown} is not a time"
    text = value.strip()
    if not text:
        return "an empty text is not a time"
    reason = time_reason(text)
    return None if reason is None else f"{shown} {reason}"


def cutover_time(value: Any) -> Any:
    """The before-validator of ``baseline.cutover_at`` (``CutoverTime``): refuses what
    ``cutover_refusal`` refuses, reads dfr's own form, and passes the rest to pydantic."""
    refusal = cutover_refusal(value)
    if refusal is not None:
        raise ValueError(f"{refusal}: {cutover_hint(refusal)}")
    if isinstance(value, str):
        text = value.strip()
        found = _DISPLAY_TIME.fullmatch(text)
        if found:
            clock = found.group(2) if len(found.group(2)) > 5 else found.group(2) + ":00"
            try:
                return datetime.strptime(f"{found.group(1)} {clock}", "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
            except ValueError:
                raise ValueError(f"{' '.join(text.split())} {NOT_REAL}: {CUTOVER_HINT}") from None
        return text
    return value


# A cut over time, checked before pydantic reads it (cutover_time). Inside the Optional, so that
# dfr config set's typing of a value (config.write._typed, the field's annotation) refuses it too.
CutoverTime = Annotated[datetime, BeforeValidator(cutover_time)]


class BaselineConfig(_Section):
    """How the target is known to match DSQL when replication starts."""

    mode: Literal["declared", "snapshot"] = Field(
        default="declared",
        description="declared: the target matched DSQL at cut over and the CDC stream was ACTIVE before it (a "
        "clone; init compares row counts). snapshot: the target is loaded from DSQL with dfr admin resync while "
        "the replicator applies the changes (a recovery, or a target that is not a clone, such as a continuous "
        "replica).",
    )
    start: Literal["trim-horizon", "at-timestamp"] = Field(
        default="trim-horizon",
        description="Where a shard with no checkpoint starts reading. at-timestamp uses cutover_at. With mode "
        "declared the first init requires at-timestamp: from the trim horizon the replicator would apply again every "
        "record from before the cut over.",
    )
    cutover_at: Optional[CutoverTime] = Field(
        default=None,
        description=f"Cut over time with a timezone, e.g. {ISO_EXAMPLE}. Required for start: at-timestamp. "
        "The clone's script (./dfr-run clone) writes it, with start: at-timestamp, into config.d/50-clone.yaml, which "
        "comes after this file.",
    )

    @field_validator("cutover_at")
    @classmethod
    def _require_timezone(cls, value: Optional[datetime]) -> Optional[datetime]:
        if value is None:
            return None
        if value.tzinfo is None:
            # A YAML timestamp without its zone (cutover_time passes a datetime on).
            raise ValueError(f"{value.isoformat()} {NO_TIMEZONE}: {ZONE_HINT}")
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def _at_timestamp_needs_time(self) -> "BaselineConfig":
        if self.start == "at-timestamp" and self.cutover_at is None:
            raise ValueError("start: at-timestamp requires cutover_at")
        return self


# --------------------------------------------------------------------------- policies


class DlqThresholdConfig(_Section):
    """Dead-letter volume that stops replication instead of quietly accumulating damage (8-6)."""

    count: int = Field(default=10, ge=1, description="Pending dead-letter records that stop replication.")
    ratio_1h: float = Field(
        default=0.001,
        gt=0,
        le=1,
        description="Share of the last hour's records sent to the dead-letter queue that stops replication.",
    )


class PolicyConfig(_Section):
    """Decisions the catalogs cannot make. Defaults stop and ask rather than guess."""

    lossy: Literal["fail", "null", "clamp"] = Field(
        default="fail",
        description="aurora-mysql: a value the target type cannot hold exactly (NaN, ±infinity, a date or number "
        "outside its range, more decimal places than the column keeps). fail sends the record to the dead-letter "
        "queue, null writes NULL into a nullable column, clamp writes the nearest value the column holds "
        "(NaN still fails). For extra fractional seconds null does not apply (they fail) and clamp rounds "
        "them; see fractional_seconds.",
    )
    fractional_seconds: Literal["fail", "round"] = Field(
        default="fail",
        description="A DSQL timestamp or time with more fractional digits than the target column (DSQL keeps 6; "
        "a MySQL DATETIME, TIMESTAMP or TIME keeps 0 unless declared with (n), and DSQL now() fills all 6). "
        "round stores it rounded to the target's precision, as the database itself would, and verify compares "
        "the rounded value. fail sends the record to the dead-letter queue, also with lossy: null; on "
        "aurora-mysql, lossy: clamp stores it rounded too. Primary key columns always fail: declare them with 6 "
        "digits.",
    )
    zero_date: Literal["fail", "zero-date", "default"] = Field(
        default="fail",
        description="aurora-mysql: NULL from DSQL for a NOT NULL DATE/DATETIME column "
        "(a zero date that became NULL during migration).",
    )
    triggers: Literal["drop-and-restore"] = Field(
        default="drop-and-restore",
        description="aurora-mysql: triggers on mapped tables are saved and dropped by init and created again by "
        "rollback --apply (the target is the replicator's alone until then). The only choice: what "
        "DSQL's own triggers or the application change there already arrives as CDC records, and a trigger "
        "firing for them would apply its effect twice. aurora-postgresql skips triggers per session instead.",
    )

    @field_validator("triggers", mode="before")
    @classmethod
    def _removed_trigger_policies(cls, value: Any) -> Any:
        if value is None:
            return "drop-and-restore"   # the default of earlier versions' generated configuration
        if value in ("guard-variable", "keep"):
            raise ValueError(f"{value} is no longer supported: triggers on replicated tables would apply DSQL's "
                             "effects a second time. Use drop-and-restore (the default) or leave policy.triggers out")
        return value
    dlq_threshold: DlqThresholdConfig = Field(
        default_factory=DlqThresholdConfig, description="When dead-letter volume stops replication."
    )
    hold_timeout_seconds: int = Field(
        default=3600,
        ge=60,
        description="How long a record blocked by a non-PK UNIQUE conflict waits before the dead-letter queue.",
    )
    crash_loop_limit: int = Field(
        default=5,
        ge=1,
        le=100,
        description="Consecutive fatal exits of the replicator before it refuses to start (exit code 3) until "
        "dfr start, which shows why and clears the stop. Stops a systemd restart loop from hiding a persistent fault.",
    )
    fragment_warn_seconds: int = Field(
        default=600,
        ge=60,
        description="A chunked record still missing fragments this long after it arrived is logged as a "
        "warning. Measured in stream time: only once every shard has been read that far.",
    )
    fragment_timeout_seconds: int = Field(
        default=86_400,
        ge=600,
        description="A chunked record still missing fragments this long (stream time) goes to the "
        "dead-letter queue. Fragments whose main record never arrives are dropped after the same time.",
    )

    @model_validator(mode="after")
    def _fragment_timeout_after_warning(self) -> "PolicyConfig":
        if self.fragment_timeout_seconds <= self.fragment_warn_seconds:
            raise ValueError("fragment_timeout_seconds must be greater than fragment_warn_seconds")
        return self


# --------------------------------------------------------------------------- runtime


class ConcurrencyConfig(_Section):
    """Conservative defaults; raise only after measuring (9-3)."""

    workers: int = Field(
        default=4, ge=1, le=64,
        description="Maximum shard worker threads: the replicator starts one per shard, up to this, and starts more "
        "when the stream splits.",
    )
    batch_rows: int = Field(default=500, ge=1, le=10_000, description="Records per target transaction.")
    batch_bytes: int = Field(
        default=16 * MiB, ge=1 * MiB, le=256 * MiB, description="Bytes per target transaction (16 MiB)."
    )
    batch_wait_seconds: float = Field(
        default=1.0, gt=0, le=60, description="Longest a partial batch waits for more records."
    )
    memory_limit_bytes: int = Field(
        default=1 * GiB,
        ge=256 * MiB,
        description="Process memory budget (1 GiB). Reading slows at 70% and pauses at 90%.",
    )
    watchdog_seconds: int = Field(
        default=300,
        ge=60,
        le=3600,
        description="The replicator exits (code 1, systemd restarts it) when a worker or the supervisor has been "
        "inside one Kinesis read, batch or job this long without a retry wait or backpressure pause.",
    )
    background_pause_lag_seconds: int = Field(
        default=300,
        ge=10,
        description="While any shard is this far behind the stream tip, cleanup jobs (watermark, ledger and "
        "GC) are skipped so the apply path gets the target's capacity. Continuous verification also waits: "
        "rounds do not start, and a running round pauses between tables.",
    )

    @model_validator(mode="after")
    def _batches_fit_in_memory(self) -> "ConcurrencyConfig":
        if self.workers * self.batch_bytes > self.memory_limit_bytes // 2:
            raise ValueError(
                "workers × batch_bytes exceeds half of memory_limit_bytes; "
                "lower workers or batch_bytes, or raise memory_limit_bytes"
            )
        return self


class RetryConfig(_Section):
    """Backoff for transient errors. Target connection errors retry without a limit (8-1)."""

    base_seconds: float = Field(default=0.5, gt=0, le=10, description="First backoff delay.")
    cap_seconds: float = Field(default=60, gt=0, le=600, description="Longest backoff delay.")
    max_retries: int = Field(
        default=10,
        ge=1,
        le=1000,
        description="Retries before a non-connection transient error is treated as permanent.",
    )

    @model_validator(mode="after")
    def _cap_not_below_base(self) -> "RetryConfig":
        if self.cap_seconds < self.base_seconds:
            raise ValueError("cap_seconds must be at least base_seconds")
        return self


class LeaseConfig(_Section):
    """Single-instance guarantee (3-10)."""

    ttl_seconds: int = Field(
        default=60,
        ge=15,
        le=600,
        description="A lease not renewed for this long can be taken over by another instance.",
    )


class ObservabilityConfig(_Section):
    """Logs, metrics and notifications. Their failures never block replication (8-16)."""

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = Field(default="INFO", description="Log level.")
    cloudwatch_enabled: bool = Field(default=True, description="Publish metrics to CloudWatch.")
    cloudwatch_namespace: str = Field(
        default="DsqlFallbackReplicator", min_length=1, description="CloudWatch metric namespace."
    )
    sns_topic_arn: Optional[str] = Field(
        default=None, description="SNS topic for verdict changes, data a rollback would lose (rows that differ, "
        "tables or columns not replicated), a failed CDC stream and replication stopping. Leave empty to send none: "
        "then nobody is told, and only dfr status shows the verdict."
    )
    activity_log: Optional[str] = Field(
        default="/var/log/dsql-fallback-replicator/activity.log",
        description="One record per command run on this host: the time (UTC), who ran it, the command (secrets "
        "masked), its exit code, how long it took and its screen's first line. dfr logs --activity shows the "
        "latest. null: no log. A directory that does not exist is skipped (a workstation); past 10 MiB the file "
        "moves to .1.",
    )
    activity_log_verbose: Optional[bool] = Field(
        default=None,
        description="The full rendering (what --verbose prints) under each command's line. null (the default) "
        "or true: every command's but the views' (status, logs, a shell, --version and help); false: the lines "
        "only. Never dfr run's (the journal has it) or config set-password's. dfr logs --activity -n 1 --output "
        "shows the last one.",
    )

    @field_validator("log_level", mode="before")
    @classmethod
    def _upper(cls, value: object) -> object:
        return value.upper() if isinstance(value, str) else value

    @field_validator("sns_topic_arn")
    @classmethod
    def _check_topic(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not value.strip():
            return None                    # left empty (sns_topic_arn: "", or DFR__...= ): no topic, as before
        if value is not None and not _SNS_ARN.match(value):
            raise ValueError("must look like arn:aws:sns:<region>:<account-id>:<topic name>")
        return value

    @property
    def sns_region(self) -> Optional[str]:
        """The Region in the topic's ARN: SNS is called there, whatever the source's Region."""
        match = _SNS_ARN.match(self.sns_topic_arn or "")
        return match.group("region") if match else None


class VerifyConfig(_Section):
    """Continuous verification while DSQL is healthy (19-11)."""

    enabled: bool = Field(default=True, description="Re-verify every replicated table while replication is on.")
    interval_seconds: int = Field(default=3600, ge=300, description="How often each table is re-verified.")
    chunk_rows: int = Field(default=10_000, ge=100, le=1_000_000, description="Rows compared per chunk.")
    source_rps: float = Field(default=5, gt=0, le=1000, description="Maximum verification queries per second against DSQL.")
    isolation: Literal["process", "thread"] = Field(
        default="process",
        description="process: verify in a child process of the replicator with an interpreter of its own, so "
        "comparing rows does not take CPU (the GIL) from applying changes. thread: inside the replicator's "
        "process.",
    )


class EvidenceConfig(_Section):
    """Evidence that nothing was missed (19)."""

    ledger_open_timeout_seconds: int = Field(
        default=600,
        ge=60,
        description="A transaction still missing records this long after its first record arrived becomes "
        "incomplete. Measured in stream time: only once every shard has been read that far.",
    )
    ledger_retention_hours: Optional[int] = Field(
        default=None,
        ge=1,
        description="How long complete transactions stay in tx_ledger. Empty: the Kinesis retention period, "
        "so a duplicate re-read from Kinesis still finds its transaction.",
    )
    canary: bool = Field(
        default=True,
        description="Write the DSQL canary row every canary_interval_seconds and measure how long it takes to "
        "reach the target. Turning it off removes the replication lag (RPO) measurement.",
    )
    canary_interval_seconds: int = Field(default=10, ge=1, le=300, description="Canary write interval.")
    canary_stall_seconds: int = Field(
        default=300,
        ge=30,
        description="canary_stalled is raised when a canary written this long ago has not reached the target.",
    )


class RollbackConfig(_Section):
    """Rollback preparation (18)."""

    lag_threshold_seconds: float = Field(
        default=5, ge=0, description="rollback --apply refuses (without --force) while canary lag is above this."
    )
    sequence_margin: int = Field(
        default=1000,
        ge=1,
        description="Added to max(id) when advancing sequences and AUTO_INCREMENT. "
        "Must be at least the DSQL identity cache size.",
    )
    # The old name (rollback.drill_reminder_days) still loads as this one through the 0.x releases (S45);
    # the layers rename it as they read a file, an environment variable or a --set.
    dry_run_reminder_days: int = Field(
        default=30, ge=1,
        validation_alias=AliasChoices("dry_run_reminder_days", "drill_reminder_days"),
        description="status adds the note dry_run_overdue when the last rollback --dry-run is older than this.",
    )
    restore_triggers: bool = Field(
        default=True,
        description="aurora-mysql: rollback --apply re-creates the triggers init saved and dropped, as the rollback "
        "account; their bodies then run with its privileges (Aurora has no SUPER to keep the DEFINER). false: "
        "rollback --apply prints them for a DBA to create as their definer instead.",
    )


# --------------------------------------------------------------------------- root


# Settings of earlier versions that are gone. A file that still has them at their defaults (an
# example configuration generated then) loads; asking for the feature is an error.
_REMOVED = {
    ("observability", "prometheus"): ("the Prometheus endpoint was never available; use CloudWatch metrics",
                                      lambda v: isinstance(v, dict) and bool(v.get("enabled"))),
    ("evidence", "apply_log"): ("evidence.apply_log was removed: tx_ledger, the dead-letter queue and verify "
                                "answer what it recorded", lambda v: bool(v)),
    ("evidence", "apply_log_retention_hours"): ("", lambda v: False),
}


class ReplicatorConfig(_Section):
    """dsql-fallback-replicator configuration."""

    @model_validator(mode="before")
    @classmethod
    def _drop_removed_settings(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        data = dict(data)
        for (section, key), (message, requested) in _REMOVED.items():
            values = data.get(section)
            if isinstance(values, dict) and key in values:
                if requested(values[key]):
                    raise ValueError(message)
                data[section] = {k: v for k, v in values.items() if k != key}
        return data

    source: SourceConfig = Field(description="Aurora DSQL source.")
    target: TargetConfig = Field(description="Aurora target.")
    mapping: MappingConfig = Field(default_factory=MappingConfig, description="Table mapping overrides.")
    baseline: BaselineConfig = Field(default_factory=BaselineConfig, description="Starting point.")
    policy: PolicyConfig = Field(default_factory=PolicyConfig, description="Decisions the catalogs cannot make.")
    concurrency: ConcurrencyConfig = Field(default_factory=ConcurrencyConfig, description="Workers and batches.")
    retry: RetryConfig = Field(default_factory=RetryConfig, description="Transient error backoff.")
    lease: LeaseConfig = Field(default_factory=LeaseConfig, description="Single-instance lease.")
    observability: ObservabilityConfig = Field(
        default_factory=ObservabilityConfig, description="Logs, metrics and notifications."
    )
    verify: VerifyConfig = Field(default_factory=VerifyConfig, description="Continuous verification.")
    evidence: EvidenceConfig = Field(default_factory=EvidenceConfig, description="Transaction ledger and canary.")
    rollback: RollbackConfig = Field(default_factory=RollbackConfig, description="The rollback (dfr rollback).")

    @model_validator(mode="after")
    def _existing_declared_needs_time(self) -> "ReplicatorConfig":
        """A database that exists now with a declared baseline (batch F, NC-05): replication starts
        at the time it last held what DSQL held, which only the person knows; from the trim
        horizon run would apply every record again (so startup's declared trim-horizon branch
        never fires in that mode)."""
        base = self.baseline
        if self.target.existing is not None and base.mode == "declared" and (
                base.start != "at-timestamp" or base.cutover_at is None):
            raise ValueError("target.existing with baseline.mode declared needs baseline.start at-timestamp and "
                             "baseline.cutover_at: the time the database last held what DSQL held")
        return self

    # What the layers found as they merged the files, the DFR__ variables and --set (a key given
    # under its old name and its new one): warnings() lists it after its own.
    _load_warnings: tuple[str, ...] = PrivateAttr(default=())

    def with_load_warnings(self, warnings: Sequence[str]) -> "ReplicatorConfig":
        """A copy with ``warnings`` from the load (``layers.build``) for ``warnings()`` to list."""
        found = self.model_copy()
        found._load_warnings = tuple(warnings)
        return found

    def with_cdc_stream(self, stream_id: str) -> "ReplicatorConfig":
        """The configuration with ``source.cdc_stream_id`` set: to the one found or recorded when the
        file leaves it out."""
        return self.model_copy(update={"source": self.source.model_copy(update={"cdc_stream_id": stream_id})})

    def warnings(self) -> list[str]:
        """Valid but risky combinations. ``init`` reports these; they do not stop anything. Each is
        one fragment, its remedy after a semicolon, lowercase with no final period (STYLE rule 2 of
        the 2026-12-07 output review)."""
        found: list[str] = []
        accounts = [self.target.credentials]
        if self.target.admin_credentials is not None:
            accounts.append(self.target.admin_credentials)
        if self.target.engine == "aurora-mysql" and any(c.iam_auth for c in accounts):
            found.append(
                "target.credentials.iam_auth with aurora-mysql is not verified: the pure-Python MySQL "
                "protocol limits passwords to 255 characters and IAM tokens are longer; prefer secret_arn"
            )
        for key, creds in (("credentials", self.target.credentials), ("admin_credentials",
                                                                       self.target.admin_credentials)):
            if creds is not None and creds.secret_arn and not _SECRET_SUFFIX.search(creds.secret_arn):
                found.append(
                    f"target.{key}.secret_arn has no -XXXXXX suffix: Secrets Manager then reads it as a partial "
                    "ARN, which can match another secret whose name ends in a hyphen and six characters; use the "
                    "full ARN, as the Secrets Manager console shows it"
                )
        return found + list(self._load_warnings)
