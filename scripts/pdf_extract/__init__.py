"""Offline Tier C PDF table extraction lane (strictly outside packaged wheel).

Extractors in this package parse zero-WAF government PDFs using Poppler utilities
(``pdftotext -layout``, ``pdfinfo``, ``pdftoppm``), enforce hard county-universe and
numeric-subtotal reconciliation gates, render visual QA page images, and emit
receipt-verified ZSTD-3 Parquet + ``.sha256.json`` + ``.odcs.json`` artifacts readable
by the pure 8-dependency ``companions.pdf_ingest`` module.
"""

from __future__ import annotations
