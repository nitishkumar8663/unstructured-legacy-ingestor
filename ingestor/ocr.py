"""Vision OCR leg: glimmer reads a page image and returns its text.

Tesseract is not installed on the Spark and installing it needs apt and
sudo, which this build does not have. The OCR leg is therefore the
vision-model path: muse-glimmer (30b-q4_K_M-dflash) on the local Ollama
roster, called over loopback. Accuracy is measured on the fixture set,
never assumed. No cloud is involved.
"""
import base64
import difflib
import json
import os
import re
import subprocess
import tempfile
import time
import urllib.request

DEFAULT_MODEL = "muse-glimmer:30b-q4_K_M-dflash"
DEFAULT_OLLAMA = "http://127.0.0.1:11434"

PROMPT = ("Transcribe all text in this image exactly, line by line. "
          "Do not add anything else.")


def _image_b64(image_path, max_side=1280):
    """Base64-encode a page image, downscaling to max_side on the long
    edge first. A full A4 page at 200 dpi is slow for the vision model
    to encode and no more legible than a 1280 px render."""
    try:
        from PIL import Image
        import io
        with Image.open(image_path) as img:
            img = img.convert("RGB")
            img.thumbnail((max_side, max_side))
            buf = io.BytesIO()
            img.save(buf, format="PNG")
            return base64.b64encode(buf.getvalue()).decode()
    except Exception:
        with open(image_path, "rb") as fh:
            return base64.b64encode(fh.read()).decode()


def ocr_image(image_path, model=DEFAULT_MODEL, ollama_url=DEFAULT_OLLAMA,
              timeout=900):
    """OCR one page image with the vision model. Returns a dict with the
    transcribed text and the wall time in seconds."""
    img = _image_b64(image_path)
    body = json.dumps({
        "model": model,
        "messages": [{"role": "user", "content": PROMPT, "images": [img]}],
        "stream": False,
        "options": {"temperature": 0, "num_ctx": 4096},
    }).encode()
    t0 = time.time()
    req = urllib.request.Request(ollama_url + "/api/chat", data=body,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        out = json.load(resp)
    return {"text": out["message"]["content"].strip(),
            "seconds": round(time.time() - t0, 1),
            "model": model}


def ocr_pdf(pdf_path, model=DEFAULT_MODEL, ollama_url=DEFAULT_OLLAMA,
            dpi=200, timeout=900):
    """OCR every page of a PDF. Pages are rendered with pdftoppm, then
    each page image goes through the vision model. Returns a list of
    per-page dicts."""
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(["pdftoppm", "-png", "-r", str(dpi), pdf_path,
                        os.path.join(tmp, "page")],
                       check=True, capture_output=True)
        pages = sorted(f for f in os.listdir(tmp) if f.endswith(".png"))
        results = []
        for page in pages:
            result = ocr_image(os.path.join(tmp, page), model=model,
                               ollama_url=ollama_url, timeout=timeout)
            result["page"] = page
            results.append(result)
        return results


def _norm(s):
    s = s.lower()
    s = re.sub(r"[^a-z0-9]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def word_accuracy(expected, actual):
    """Token-level accuracy between expected and OCR text, 0..1, using
    difflib on whitespace tokens. Forgiving about case and punctuation,
    strict about digits and letters."""
    exp = _norm(expected).split()
    act = _norm(actual).split()
    if not exp:
        return 1.0 if not act else 0.0
    return round(difflib.SequenceMatcher(None, exp, act).ratio(), 4)


def fields_matched(key_fields, ocr_text):
    """Check each key field string appears in the OCR text (normalised).
    Returns (matched, missing) lists."""
    joined = _norm(ocr_text)
    matched, missing = [], []
    for field in key_fields:
        (matched if _norm(field) in joined else missing).append(field)
    return matched, missing


def measure_ocr(pages, model=DEFAULT_MODEL, ollama_url=DEFAULT_OLLAMA):
    """Measure OCR accuracy on a fixture set.

    pages: list of dicts with keys image (path), ground_truth (path or
    text), key_fields (list of strings that must appear exactly).
    Returns a report dict with per-page accuracy and field matches.
    """
    results = []
    for page in pages:
        gt = page["ground_truth"]
        if os.path.exists(str(gt)):
            with open(gt) as fh:
                gt = fh.read()
        ocr = ocr_image(page["image"], model=model, ollama_url=ollama_url)
        matched, missing = fields_matched(page["key_fields"], ocr["text"])
        results.append({
            "image": os.path.basename(page["image"]),
            "word_accuracy": word_accuracy(gt, ocr["text"]),
            "fields_matched": matched,
            "fields_missing": missing,
            "seconds": ocr["seconds"],
        })
    total = len(results)
    return {
        "model": model,
        "pages": results,
        "mean_word_accuracy": round(
            sum(r["word_accuracy"] for r in results) / total, 4) if total else 0.0,
        "all_fields_matched": all(not r["fields_missing"] for r in results),
    }
