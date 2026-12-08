"""The live demo's new source: six products, written as a real Parquet file with pyarrow."""

from __future__ import annotations

import io

PRODUCTS = [
    (1, "Espresso machine", "Kitchen"),
    (2, "Office chair", "Furniture"),
    (3, "USB-C cable", "Electronics"),
    (4, "Standing desk lamp", "Furniture"),
    (5, "Headphones", "Electronics"),
    (6, "Coffee beans 1 kg", "Kitchen"),
]


def products_parquet() -> bytes:
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.table(
        {
            "product_id": pa.array([p[0] for p in PRODUCTS], pa.int32()),
            "name": pa.array([p[1] for p in PRODUCTS], pa.string()),
            "category": pa.array([p[2] for p in PRODUCTS], pa.string()),
        }
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()
