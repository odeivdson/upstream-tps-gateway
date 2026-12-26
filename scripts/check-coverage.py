#!/usr/bin/env python3
"""Aggregates Cobertura XML coverage reports (union of line hits) and enforces a minimum line coverage gate."""

import glob
import sys
import xml.etree.ElementTree as ET


def main() -> int:
    if len(sys.argv) < 3:
        print("Usage: check-coverage.py <min_percent> <glob1> [glob2 ...]", file=sys.stderr)
        return 2

    min_pct = float(sys.argv[1])
    files: list[str] = []
    for pattern in sys.argv[2:]:
        files.extend(glob.glob(pattern, recursive=True))

    if not files:
        print("No coverage.cobertura.xml files found.", file=sys.stderr)
        return 1

    # Union of line hits per (package, class, filename, line_number)
    lines_map: dict[tuple[str, str, int], int] = {}
    pkg_lines: dict[str, dict[tuple[str, int], int]] = {}

    for path in sorted(set(files)):
        tree = ET.parse(path)
        root = tree.getroot()
        for pkg in root.findall(".//package"):
            pkg_name = pkg.attrib.get("name", "unknown")
            if pkg_name.endswith("Tests"):
                continue
            pdict = pkg_lines.setdefault(pkg_name, {})
            for cls in pkg.findall(".//class"):
                fname = cls.attrib.get("filename", "")
                for line in cls.findall("./lines/line"):
                    lnum = int(line.attrib["number"])
                    hits = int(line.attrib.get("hits", "0"))
                    key = (pkg_name, fname, lnum)
                    lines_map[key] = max(lines_map.get(key, 0), hits)
                    pkey = (fname, lnum)
                    pdict[pkey] = max(pdict.get(pkey, 0), hits)

    total = len(lines_map)
    covered = sum(1 for h in lines_map.values() if h > 0)
    pct = (covered / total * 100.0) if total else 0.0

    print(f"Combined line coverage: {covered}/{total} ({pct:.2f}%) across {len(set(files))} report(s)")
    for pkg_name in sorted(pkg_lines):
        pdict = pkg_lines[pkg_name]
        ptotal = len(pdict)
        pcov = sum(1 for h in pdict.values() if h > 0)
        ppct = (pcov / ptotal * 100.0) if ptotal else 0.0
        print(f"  - {pkg_name}: {pcov}/{ptotal} ({ppct:.2f}%)")

    if pct < min_pct:
        print(f"FAIL: combined line coverage {pct:.2f}% is below threshold {min_pct:.2f}%", file=sys.stderr)
        return 1

    print(f"PASS: combined line coverage {pct:.2f}% >= {min_pct:.2f}%")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
