"""Frozen eval runner: Unstructured Legacy Ingestor.

Runs the 100 frozen cases (70 dev / 30 holdout) from eval/cases.py
and writes the results JSON under eval/runs/. Exit code 0 only when
every case passes.

OCR budget: at most 2 glimmer model calls per full run, via the
cache in cases.py (one call per fixture page). The runner fails
fast when local Ollama or the glimmer model is unavailable, instead
of silently passing the OCR cases.

Usage:
    python3 eval/run_eval.py [--out results.json] [--only D1 D2 ...]
"""
import argparse
import json
import os
import sys
import time
import traceback
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import cases  # noqa: E402
from ingestor.ocr import DEFAULT_MODEL  # noqa: E402

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUNS_DIR = os.path.join(PROJECT_ROOT, "eval", "runs")


def _scrub(text):
    """Replace the absolute project path in a traceback with a
    relative one, so result files carry no home paths."""
    return text.replace(PROJECT_ROOT, ".")


def _glimmer_available():
    """True when local Ollama answers and lists the glimmer model."""
    try:
        with urllib.request.urlopen(
                "http://127.0.0.1:11434/api/tags", timeout=10) as resp:
            tags = json.load(resp)
        names = {m.get("name") for m in tags.get("models", [])}
        return DEFAULT_MODEL in names
    except Exception:  # noqa: BLE001 - preflight only
        return False


def run_set(label, case_list, only=None):
    results = []
    passed = 0
    for case_id, name, fn in case_list:
        if only is not None and case_id not in only:
            continue
        started = time.time()
        try:
            fn()
            results.append({"id": case_id, "name": name, "pass": True,
                            "ms": round((time.time() - started) * 1000, 1)})
            passed += 1
            print("PASS %s %s" % (case_id, name), flush=True)
        except Exception as exc:  # noqa: BLE001 - record and continue
            results.append({"id": case_id, "name": name, "pass": False,
                            "error": "%s: %s" % (type(exc).__name__, exc),
                            "traceback": _scrub(traceback.format_exc()),
                            "ms": round((time.time() - started) * 1000, 1)})
            print("FAIL %s %s: %s" % (case_id, name, exc), flush=True)
    total = len(results)
    print("%s: %d/%d passed" % (label, passed, total), flush=True)
    return results, passed, total


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default=None,
                        help="results JSON path (default eval/runs/results-<ts>.json)")
    parser.add_argument("--only", nargs="*",
                        default=None,
                        help="run only these case ids")
    args = parser.parse_args()

    # Glimmer on local Ollama is a hard requirement for the OCR
    # cases, not a skip: fail fast with a clear error instead of
    # silently passing.
    if not _glimmer_available():
        print("FAIL: local Ollama does not list %s, OCR leg cannot run"
              % DEFAULT_MODEL, flush=True)
        return 2

    dev_results, dev_pass, dev_total = run_set(
        "dev", cases.DEV_CASES, args.only)
    hold_results, hold_pass, hold_total = run_set(
        "holdout", cases.HOLDOUT_CASES, args.only)

    stamp = time.strftime("%Y-%m-%dT%H%M%SZ", time.gmtime())
    out_path = args.out or os.path.join(
        RUNS_DIR, "results-%s.json" % stamp)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    payload = {
        "version": "v2",
        "run_at": stamp,
        "dev": {"passed": dev_pass, "total": dev_total,
                "cases": dev_results},
        "holdout": {"passed": hold_pass, "total": hold_total,
                    "cases": hold_results},
        "total_passed": dev_pass + hold_pass,
        "total": dev_total + hold_total,
    }
    with open(out_path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2)
    print("results: %s" % out_path, flush=True)
    print("TOTAL: %d/%d passed (dev %d/%d, holdout %d/%d)"
          % (dev_pass + hold_pass, dev_total + hold_total,
             dev_pass, dev_total, hold_pass, hold_total), flush=True)
    return 0 if (dev_pass == dev_total and hold_pass == hold_total) else 1


if __name__ == "__main__":
    sys.exit(main())
