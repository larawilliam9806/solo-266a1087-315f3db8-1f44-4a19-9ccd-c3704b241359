#!/usr/bin/env python3
"""Minimal stdlib JSON path extractor used by scripts/demo.sh.

Supports dot-separated keys and ``[index]`` / ``[-1]`` segments, e.g.::

    python3 jsonpath.py response.json 'drill.attempts[0].create_op_id'

Scalar values are printed raw; objects/arrays are printed as compact JSON.
"""

from __future__ import annotations

import json
import re
import sys

_TOKEN_RE = re.compile(r"[^.\[\]]+|\[(-?\d+)\]")


def resolve(data, path: str):
    current = data
    for match in _TOKEN_RE.finditer(path):
        if match.group(1) is not None:
            current = current[int(match.group(1))]
        else:
            current = current[match.group(0)]
    return current


def main() -> int:
    if len(sys.argv) != 3:
        print("usage: jsonpath.py <file> <path>", file=sys.stderr)
        return 2
    with open(sys.argv[1], "r", encoding="utf-8") as handle:
        data = json.load(handle)
    value = resolve(data, sys.argv[2])
    if isinstance(value, (dict, list)):
        print(json.dumps(value, ensure_ascii=False))
    elif value is None:
        print("")
    else:
        print(str(value))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
