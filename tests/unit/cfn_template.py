# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Reading and "deploying" a CloudFormation template the way CloudFormation does, offline.

For the tests of ``setup cloudformation``: what a parameter value has to pass before anything
is created, and what the resources then hold.
"""

from __future__ import annotations

import re
from typing import Any, Callable, Optional

import yaml


class CfnLoader(yaml.SafeLoader):
    """Reads a template as CloudFormation does: a short-form tag is its long-form function."""


def _intrinsic(name: str) -> Any:
    def construct(loader: yaml.SafeLoader, node: yaml.Node) -> dict[str, Any]:
        if isinstance(node, yaml.SequenceNode):
            return {name: loader.construct_sequence(node, deep=True)}
        value = loader.construct_scalar(node)  # type: ignore[arg-type]
        return {name: value.split(".", 1) if name == "Fn::GetAtt" else value}
    return construct


for _tag, _function in (("!Ref", "Ref"), ("!GetAtt", "Fn::GetAtt"), ("!Sub", "Fn::Sub"), ("!Not", "Fn::Not"),
                        ("!Equals", "Fn::Equals"), ("!If", "Fn::If"), ("!Join", "Fn::Join")):
    CfnLoader.add_constructor(_tag, _intrinsic(_function))


class Refused(Exception):
    """CloudFormation refused the deploy before creating or changing anything."""


def _number(text: str) -> Optional[float]:
    try:
        return float(text)
    except ValueError:
        return None


def _checked(name: str, spec: dict[str, Any], value: str) -> str:
    """``value`` if it satisfies the parameter's constraints, as CloudFormation checks them."""
    if "AllowedValues" in spec and value not in [str(v) for v in spec["AllowedValues"]]:
        raise Refused(f"Parameter '{name}' must be one of AllowedValues")
    if spec["Type"] == "Number":
        number = _number(value)
        if number is None:
            raise Refused(f"Parameter '{name}' must be a number")
        if "MinValue" in spec and number < spec["MinValue"]:
            raise Refused(f"Parameter '{name}' must be a number not less than {spec['MinValue']}")
        if "MaxValue" in spec and number > spec["MaxValue"]:
            raise Refused(f"Parameter '{name}' must be a number not greater than {spec['MaxValue']}")
        return value
    if not spec.get("MinLength", 0) <= len(value) <= spec.get("MaxLength", len(value)):
        raise Refused(f"Parameter '{name}' has the wrong length")
    # The whole value must match (CloudFormation's Java ``matches``).
    if "AllowedPattern" in spec and re.fullmatch(spec["AllowedPattern"], value) is None:
        raise Refused(f"Parameter '{name}' failed to satisfy constraint: "
                      f"{spec.get('ConstraintDescription', 'must match pattern ' + spec['AllowedPattern'])}")
    return value


def parameter_values(template: dict[str, Any], **given: str) -> dict[str, str]:
    """The parameter values CloudFormation accepts for ``given``, or ``Refused``: a parameter
    without a default must be given, each value must satisfy its constraints, and then every
    assertion of the template's Rules whose RuleCondition holds (or that has none) must hold."""
    parameters = template["Parameters"]
    if set(given) - set(parameters):
        raise Refused(f"Parameters: {sorted(set(given) - set(parameters))} do not exist in the template")
    values: dict[str, str] = {}
    for name, spec in parameters.items():
        if name not in given and "Default" not in spec:
            raise Refused(f"Parameters: [{name}] must have values")
        value = given[name] if name in given else spec["Default"]
        assert isinstance(value, str) or spec["Type"] == "Number", (name, value)
        values[name] = _checked(name, spec, str(value))
    resolve = _resolver(values)
    for name, rule in template.get("Rules", {}).items():
        if "RuleCondition" in rule and resolve(rule["RuleCondition"]) is not True:
            continue
        for assertion in rule["Assertions"]:
            if resolve(assertion["Assert"]) is not True:
                raise Refused(f"Rule {name}: {assertion.get('AssertDescription', 'an assertion failed')}")
    return values


def deploy(template: dict[str, Any], **given: str) -> dict[str, Any]:
    """The resources CloudFormation creates from ``template`` with these parameter values. The
    values are checked first (``parameter_values``). Then the conditions, the resources whose
    condition holds, and Ref, Fn::Sub, Fn::Join, Fn::Not and Fn::Equals resolved (a Ref to a
    Number parameter is its text, as in CloudFormation). Any other function is an error: what a
    template may use is for its own tests to say (the print-setup template uses no Fn::Sub)."""
    values = parameter_values(template, **given)
    resolve = _resolver(values)
    conditions = {name: resolve(condition) for name, condition in template.get("Conditions", {}).items()}
    return {name: resolve(resource) for name, resource in template["Resources"].items()
            if conditions.get(resource.get("Condition"), True)}


def _resolver(values: dict[str, str]) -> Callable[[Any], Any]:
    """Resolves Ref, Fn::Sub (one string), Fn::Join, Fn::Not and Fn::Equals with these values."""

    def substitute(match: re.Match[str]) -> str:
        assert match[1] in values, f"${{{match[1]}}} names no parameter"
        return values[match[1]]

    def resolve(node: Any) -> Any:
        if isinstance(node, dict) and len(node) == 1:
            [(key, arg)] = node.items()
            if key == "Ref":
                return values[arg]
            if key == "Fn::Sub":
                assert isinstance(arg, str), "only the one-string form of Fn::Sub"
                return re.sub(r"\$\{([^}]+)\}", substitute, arg)
            if key == "Fn::Join":
                return arg[0].join(resolve(part) for part in arg[1])
            if key == "Fn::Not":
                return not resolve(arg[0])
            if key == "Fn::Equals":
                return resolve(arg[0]) == resolve(arg[1])
            assert not key.startswith("Fn::"), key
        if isinstance(node, dict):
            return {key: resolve(value) for key, value in node.items()}
        if isinstance(node, list):
            return [resolve(value) for value in node]
        return node

    return resolve


def strings(node: Any) -> list[str]:
    """Every string in ``node``, keys included."""
    if isinstance(node, dict):
        return [text for key, value in node.items() for text in (*strings(key), *strings(value))]
    if isinstance(node, list):
        return [text for value in node for text in strings(value)]
    return [node] if isinstance(node, str) else []


__all__ = ["CfnLoader", "Refused", "deploy", "parameter_values", "strings"]
