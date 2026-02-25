from __future__ import annotations

import re
from pathlib import Path

from fastapi import FastAPI
from pydantic import BaseModel, Field
from pypdf import PdfReader


class ExtractRequest(BaseModel):
    document_path: str = Field(description="Absolute path to the uploaded PDF file")
    data_points: list[str] = Field(description="Requested fields to extract")


class ExtractResponse(BaseModel):
    extracted_data: dict[str, str]
    error: str | None = None


app = FastAPI(title="NLP PDF Extraction Service", version="0.1.0")


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/extract", response_model=ExtractResponse)
def extract(request: ExtractRequest) -> ExtractResponse:
    document_path = Path(request.document_path)
    if not document_path.exists() or not document_path.is_file():
        return ExtractResponse(extracted_data={}, error=f"document does not exist: {document_path}")

    data_points = [point.strip() for point in request.data_points if point.strip()]
    if not data_points:
        return ExtractResponse(extracted_data={}, error="at least one data point is required")

    try:
        text = _extract_text(document_path)
    except Exception as exc:  # noqa: BLE001
        return ExtractResponse(extracted_data={}, error=f"failed to parse PDF: {exc}")

    extracted = {point: _extract_data_point(text, point) for point in data_points}
    return ExtractResponse(extracted_data=extracted, error=None)


def _extract_text(document_path: Path) -> str:
    reader = PdfReader(str(document_path))
    pages = []
    for page in reader.pages:
        page_text = page.extract_text() or ""
        pages.append(page_text)
    return "\n".join(pages)


def _extract_data_point(text: str, data_point: str) -> str:
    escaped_point = re.escape(data_point)

    label_value_regex = re.compile(
        rf"(?im)\b{escaped_point}\b\s*[:\-]\s*(.+?)(?:$|\n)",
    )
    label_match = label_value_regex.search(text)
    if label_match:
        return _clean_value(label_match.group(1))

    for line in text.splitlines():
        if data_point.lower() not in line.lower():
            continue
        inline_regex = re.compile(rf"(?i)\b{escaped_point}\b\s*(.+)")
        inline_match = inline_regex.search(line)
        if not inline_match:
            continue
        value = _clean_value(inline_match.group(1))
        if value and value.lower() != data_point.lower():
            return value

    return "NOT_FOUND"


def _clean_value(value: str) -> str:
    return re.sub(r"\s+", " ", value).strip(" \t\r\n:;-")
