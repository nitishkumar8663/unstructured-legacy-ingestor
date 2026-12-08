"""Chunked vector store: SQLite-backed, keyword search over chunks.

Records are chunked into overlapping text chunks and stored with their
source and source id. Search is keyword (FTS5 when available, LIKE
fallback). An optional embedding leg tries bge-m3 through the local
Ollama roster and degrades silently to keyword-only when Ollama
embeddings are unavailable; no embedding-quality claim is made.
"""
import json
import os
import sqlite3
import urllib.request

CHUNK_CHARS = 400
CHUNK_OVERLAP = 50


def chunk_text(text, size=CHUNK_CHARS, overlap=CHUNK_OVERLAP):
    """Split text into overlapping chunks. Short texts stay one chunk."""
    text = " ".join(text.split())
    if len(text) <= size:
        return [text] if text else []
    chunks = []
    start = 0
    while start < len(text):
        end = min(start + size, len(text))
        chunks.append(text[start:end])
        if end == len(text):
            break
        start = end - overlap
    return chunks


def try_embed(text, ollama_url="http://127.0.0.1:11434",
              model="bge-m3:latest", timeout=30):
    """Return an embedding vector, or None when Ollama embeddings are
    unavailable. Never raises: the store works keyword-only without it."""
    try:
        body = json.dumps({"model": model, "prompt": text}).encode()
        req = urllib.request.Request(ollama_url + "/api/embeddings",
                                     data=body,
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.load(resp)["embedding"]
    except Exception:
        return None


class ChunkedVectorStore:
    """SQLite chunk store with keyword search."""

    def __init__(self, db_path, ollama_url="http://127.0.0.1:11434"):
        self.db_path = db_path
        self.ollama_url = ollama_url
        self.conn = sqlite3.connect(db_path)
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS chunks ("
            "id INTEGER PRIMARY KEY, source TEXT, source_id TEXT, "
            "chunk_index INTEGER, text TEXT, embedding TEXT)")
        try:
            self.conn.execute(
                "CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts "
                "USING fts5(text, content='chunks', content_rowid='id')")
            self.fts = True
        except sqlite3.OperationalError:
            self.fts = False
        self.conn.commit()

    def add_record(self, source, source_id, text, embed=False):
        """Chunk one record's text and store the chunks. Returns the
        number of chunks stored."""
        count = 0
        for i, chunk in enumerate(chunk_text(text)):
            embedding = None
            if embed:
                vec = try_embed(chunk, ollama_url=self.ollama_url)
                embedding = json.dumps(vec) if vec is not None else None
            cur = self.conn.execute(
                "INSERT INTO chunks (source, source_id, chunk_index, text, embedding)"
                " VALUES (?, ?, ?, ?, ?)",
                (source, source_id, i, chunk, embedding))
            if self.fts:
                self.conn.execute(
                    "INSERT INTO chunks_fts (rowid, text) VALUES (?, ?)",
                    (cur.lastrowid, chunk))
            count += 1
        self.conn.commit()
        return count

    def search(self, query, limit=10):
        """Keyword search. All query tokens must appear (AND). Returns
        matching chunk rows as dicts."""
        tokens = [t for t in query.lower().split() if t]
        if not tokens:
            return []
        if self.fts:
            match = " AND ".join('"%s"' % t.replace('"', "") for t in tokens)
            rows = self.conn.execute(
                "SELECT c.source, c.source_id, c.chunk_index, c.text "
                "FROM chunks_fts f JOIN chunks c ON c.id = f.rowid "
                "WHERE chunks_fts MATCH ? LIMIT ?",
                (match, limit)).fetchall()
        else:
            clauses = " AND ".join("text LIKE ?" for _ in tokens)
            rows = self.conn.execute(
                "SELECT source, source_id, chunk_index, text FROM chunks "
                "WHERE " + clauses + " LIMIT ?",
                tuple("%" + t + "%" for t in tokens) + (limit,)).fetchall()
        return [{"source": r[0], "source_id": r[1],
                 "chunk_index": r[2], "text": r[3]} for r in rows]

    def chunk_count(self):
        return self.conn.execute("SELECT COUNT(*) FROM chunks").fetchone()[0]

    def close(self):
        self.conn.close()


def record_text(source, record):
    """Render one record as searchable text for chunking."""
    if source == "invoice":
        parts = ["Invoice %s dated %s" % (record["invoice_number"],
                                          record["invoice_date"])]
        for line in record["lines"]:
            parts.append("%s quantity %d amount %.2f"
                         % (line["description"], line["quantity"],
                            line["amount"]))
        parts.append("Total %.2f" % record["total"])
        return ". ".join(parts)
    fields = []
    for key in ("customer_id", "name", "email", "signup_date",
                "balance_gbp", "status"):
        if key in record and record[key] not in (None, ""):
            fields.append("%s %s" % (key.replace("_", " "), record[key]))
    return ". ".join(fields)
