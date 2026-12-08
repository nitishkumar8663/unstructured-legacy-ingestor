"""dbt-style SQL transforms: plain SQL files run in manifest order.

No dbt is installed on the Spark and it is too heavy for this box. The
transform leg is therefore SQL files plus a manifest, applied in order
against SQLite, with an applied-transforms table so a second run is a
no-op. The shape is the dbt shape (ordered models, manifest, idempotent
runs) without the dbt binary.
"""
import json
import os
import sqlite3

HERE = os.path.dirname(os.path.abspath(__file__))


def run_transforms(db_path, transforms_dir=None):
    """Apply every transform in manifest order. Returns the list of
    filenames applied by this call (empty on a repeat run)."""
    transforms_dir = transforms_dir or os.path.join(HERE, "transforms")
    with open(os.path.join(transforms_dir, "manifest.json")) as fh:
        manifest = json.load(fh)
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE IF NOT EXISTS applied_transforms ("
                 "name TEXT PRIMARY KEY, applied_at TEXT)")
    applied = []
    for name in manifest["transforms"]:
        done = conn.execute(
            "SELECT 1 FROM applied_transforms WHERE name = ?",
            (name,)).fetchone()
        if done:
            continue
        with open(os.path.join(transforms_dir, name)) as fh:
            conn.executescript(fh.read())
        conn.execute(
            "INSERT INTO applied_transforms (name, applied_at) "
            "VALUES (?, datetime('now'))", (name,))
        conn.commit()
        applied.append(name)
    conn.close()
    return applied
