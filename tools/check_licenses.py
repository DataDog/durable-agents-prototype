# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""Keep LICENSE-3rdparty.csv in sync with the installed dependencies.

    python tools/check_licenses.py           # fail if a dependency is missing or uses a disallowed license
    python tools/check_licenses.py --write   # regenerate LICENSE-3rdparty.csv from the installed packages

Run it in an environment where the optional dependencies are installed
(requirements-temporal.txt and requirements-tracing.txt).
"""
from __future__ import annotations

import csv
import sys
from importlib import metadata
from pathlib import Path

CSV_PATH = Path(__file__).resolve().parent.parent / "LICENSE-3rdparty.csv"
ALLOWED = {"MIT", "Apache-2.0", "BSD-2-Clause", "BSD-3-Clause", "ISC", "PSF-2.0",
           "BSD-3-Clause OR Apache-2.0", "Apache-2.0 OR BSD-3-Clause", "Apache-2.0 OR MIT", "MIT OR Apache-2.0"}
IGNORED = {"pip", "setuptools", "wheel"}  # Packaging tools, not dependencies of the demo.
# Packages whose metadata doesn't state an SPDX license. Each was checked against the project's LICENSE file.
KNOWN = {"ddtrace": ("BSD-3-Clause OR Apache-2.0", "Datadog, Inc."),
         # Stub package required by ddtrace and published from the dd-trace-py repository. It ships no license file.
         "ddtrace-internal": ("BSD-3-Clause OR Apache-2.0", "Datadog, Inc.")}

CLASSIFIER_SPDX = {
    "License :: OSI Approved :: MIT License": "MIT",
    "License :: OSI Approved :: Apache Software License": "Apache-2.0",
    "License :: OSI Approved :: BSD License": "BSD-3-Clause",
    "License :: OSI Approved :: ISC License (ISCL)": "ISC",
    "License :: OSI Approved :: Python Software Foundation License": "PSF-2.0",
}
TEXT_SPDX = {"mit": "MIT", "mit license": "MIT", "apache-2.0": "Apache-2.0", "apache 2.0": "Apache-2.0",
             "apache license 2.0": "Apache-2.0", "apache software license": "Apache-2.0", "bsd-3-clause": "BSD-3-Clause",
             "bsd": "BSD-3-Clause", "3-clause bsd license": "BSD-3-Clause", "isc": "ISC", "psf-2.0": "PSF-2.0"}


def spdx(dist):
    meta = dist.metadata
    expr = meta.get("License-Expression")
    if expr:
        return expr.strip()
    classifiers = sorted({CLASSIFIER_SPDX[c] for c in meta.get_all("Classifier") or [] if c in CLASSIFIER_SPDX})
    if len(classifiers) == 1:
        return classifiers[0]
    if len(classifiers) > 1:
        return " OR ".join(classifiers)
    text = (meta.get("License") or "").strip().lower()
    return TEXT_SPDX.get(text, "UNKNOWN")


def installed():
    rows = {}
    for dist in metadata.distributions():
        name = (dist.metadata.get("Name") or "").strip()
        if not name or name.lower() in IGNORED:
            continue
        if name.lower() in KNOWN:
            license_id, holder = KNOWN[name.lower()]
            rows[name.lower()] = {"Component": name, "Origin": f"https://pypi.org/project/{name}/",
                                  "License": license_id, "Copyright": holder}
            continue
        author = dist.metadata.get("Author") or dist.metadata.get("Author-email") or dist.metadata.get("Maintainer") or ""
        rows[name.lower()] = {"Component": name, "Origin": f"https://pypi.org/project/{name}/",
                              "License": spdx(dist), "Copyright": author.split("<")[0].strip().strip('"') or "See project"}
    return rows


def main(argv):
    rows = installed()
    if "--write" in argv:
        with CSV_PATH.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=["Component", "Origin", "License", "Copyright"])
            writer.writeheader()
            for key in sorted(rows):
                writer.writerow(rows[key])
        print(f"Wrote {len(rows)} components to {CSV_PATH.name}")
    with CSV_PATH.open(newline="") as f:
        listed = {r["Component"].lower(): r for r in csv.DictReader(f)}
    problems = [f"{rows[k]['Component']} is installed but not listed" for k in rows if k not in listed]
    problems += [f"{r['Component']} uses {r['License']}, which isn't on the allow-list"
                 for r in listed.values() if r["License"] not in ALLOWED]
    for p in problems:
        print(f"FAIL: {p}")
    if not problems:
        print(f"OK: {len(listed)} components, all listed with allowed licenses")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
