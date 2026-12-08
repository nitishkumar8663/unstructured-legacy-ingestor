"""Mock mainframe connectors.

There is no mainframe to connect to. Both connectors below are MOCKS
with realistic fixtures: they implement the same interface a real
connector would expose (connect, query, close) and return fixture rows
through it, so the pipeline code that consumes them is identical to
what a real connector would feed. The README says this too. Nothing
here proves a live legacy integration.
"""
import json
import os


class MainframeConnector:
    """The interface a real mainframe connector would implement."""

    name = "base"

    def connect(self):
        raise NotImplementedError

    def query(self, table):
        raise NotImplementedError

    def close(self):
        raise NotImplementedError


def parse_cobol_export(text):
    """Parse a fixed-width COBOL-style export.

    Layout: HDR record (3-char type, 20-char system name, 8-char date),
    detail records (10-char customer id, 20-char name, 9-digit balance
    in pence, 8-char status, 8-char signup date YYYYMMDD), TRL record
    (3-char type, 8-digit detail count). Returns header, records, and
    the trailer count.
    """
    header, records, trailer_count = None, [], None
    for line in text.splitlines():
        if not line.strip():
            continue
        if line.startswith("HDR"):
            header = {"system": line[3:23].strip(),
                      "export_date": line[23:31].strip()}
        elif line.startswith("TRL"):
            trailer_count = int(line[3:11])
        else:
            records.append({
                "customer_id": line[0:10].strip(),
                "name": line[10:30].strip(),
                "balance_gbp": int(line[30:39]) / 100.0,
                "status": line[39:47].strip().lower(),
                "signup_date": line[47:55].strip(),
            })
    return {"header": header, "records": records,
            "trailer_count": trailer_count}


class MockVSAMConnector(MainframeConnector):
    """MOCK VSAM connector: reads the fixed-width COBOL export fixture
    and returns its detail records. No live mainframe is involved."""

    name = "mock-vsam"

    def __init__(self, fixture_path):
        self.fixture_path = fixture_path
        self._parsed = None

    def connect(self):
        with open(self.fixture_path) as fh:
            self._parsed = parse_cobol_export(fh.read())
        return {"system": self._parsed["header"]["system"],
                "mock": True}

    def query(self, table):
        if self._parsed is None:
            raise RuntimeError("not connected: call connect() first")
        if table != "customers":
            raise ValueError("unknown table %r" % table)
        return [dict(r) for r in self._parsed["records"]]

    def trailer_count(self):
        if self._parsed is None:
            raise RuntimeError("not connected: call connect() first")
        return self._parsed["trailer_count"]

    def close(self):
        self._parsed = None


class MockDB2Connector(MainframeConnector):
    """MOCK DB2 connector: returns fixture rows from a JSON file.
    No live mainframe is involved."""

    name = "mock-db2"

    def __init__(self, fixture_path):
        self.fixture_path = fixture_path
        self._rows = None

    def connect(self):
        with open(self.fixture_path) as fh:
            self._rows = json.load(fh)
        return {"rows": len(self._rows), "mock": True}

    def query(self, table):
        if self._rows is None:
            raise RuntimeError("not connected: call connect() first")
        if table != "customers":
            raise ValueError("unknown table %r" % table)
        return [dict(r) for r in self._rows]

    def close(self):
        self._rows = None


def fixture_dir():
    return os.path.join(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__))), "fixtures")
