"""Check that a new version of a message contract is compatible with the current one.

  python analytics/contracts/compatibility.py OLD.schema.json NEW.schema.json

Compatible means both directions keep working while producers and consumers are
upgraded one at a time: consumers on the new contract can read old messages, and
consumers on the old contract can read new ones (they ignore unknown fields). For a
flat JSON object contract, that allows exactly one kind of change:

  compatible  adding an optional property; editing descriptions, titles or $id
  breaking    removing a property; changing its type, format, bounds, length,
              pattern or allowed values; adding a required property; making a property
              required or optional; forbidding extra properties

Exit code 0 = compatible, 1 = breaking (each problem is printed), 2 = not a valid schema.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

# Keywords that only document; changing them cannot break a reader.
DOCUMENTATION = {"description", "title", "$comment", "examples", "default"}


def breaking_changes(old: dict, new: dict) -> list[str]:
    problems = []
    if old.get("type") != new.get("type"):
        problems.append(f"top-level type changed: {old.get('type')!r} -> {new.get('type')!r}")
    if old.get("additionalProperties", True) is not False and new.get("additionalProperties", True) is False:
        problems.append("extra properties are now forbidden; new optional fields could never be added")

    old_props, new_props = old.get("properties", {}), new.get("properties", {})
    old_required, new_required = set(old.get("required", [])), set(new.get("required", []))

    for name, old_spec in old_props.items():
        if name not in new_props:
            problems.append(f"{name}: removed")
            continue
        new_spec = new_props[name]
        for keyword in sorted((set(old_spec) | set(new_spec)) - DOCUMENTATION):
            if old_spec.get(keyword) != new_spec.get(keyword):
                problems.append(
                    f"{name}: {keyword} changed: {old_spec.get(keyword)!r} -> {new_spec.get(keyword)!r}"
                )
        if (name in old_required) != (name in new_required):
            now = "required" if name in new_required else "optional"
            problems.append(f"{name}: is now {now}")

    for name in new_props.keys() - old_props.keys():
        if name in new_required:
            problems.append(f"{name}: added as required; old messages do not have it")
    for name in new_required - new_props.keys():
        problems.append(f"{name}: required but not defined")
    return problems


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__)
        return 2
    old, new = (json.loads(Path(p).read_text(encoding="utf-8")) for p in argv)
    try:
        Draft202012Validator.check_schema(new)
    except SchemaError as error:
        print(f"NOT A VALID SCHEMA: {argv[1]}: {error.message}")
        return 2
    problems = breaking_changes(old, new)
    added = sorted(new.get("properties", {}).keys() - old.get("properties", {}).keys())
    if problems:
        print(f"BREAKING: {argv[1]} is not compatible with {argv[0]}:")
        for problem in problems:
            print(f"  - {problem}")
        return 1
    print(f"COMPATIBLE: {argv[1]}" + (f" (adds optional: {', '.join(added)})" if added else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
