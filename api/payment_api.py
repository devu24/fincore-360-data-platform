
from pathlib import Path
import json

from fastapi import FastAPI, HTTPException, Query

app = FastAPI(
    title="FinCore 360 Payment Gateway",
    description="Synthetic financial payment source system",
    version="1.0.0"
)

DATA_FILE = (
    Path(__file__).resolve().parents[1]
    / "data-generation"
    / "output"
    / "payments.jsonl"
)


def load_payments():

    if not DATA_FILE.exists():

        raise HTTPException(
            status_code=503,
            detail="Payment data not generated yet"
        )

    records = []

    with open(DATA_FILE, encoding="utf-8") as file:

        for line in file:

            if line.strip():

                records.append(json.loads(line))

    return records


@app.get("/health")
def health():

    return {
        "service": "payment-gateway",
        "status": "healthy"
    }


@app.get("/payments")
def get_payments(
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    status: str | None = None
):

    records = load_payments()

    if status:

        records = [
            record for record in records
            if record["status"].upper() == status.upper()
        ]

    total = len(records)

    result = records[offset:offset + limit]

    return {
        "source": "FinCore Payment Gateway",
        "total_records": total,
        "limit": limit,
        "offset": offset,
        "data": result
    }


@app.get("/payments/{payment_id}")
def get_payment(payment_id: str):

    records = load_payments()

    for record in records:

        if record["payment_id"] == payment_id:

            return record

    raise HTTPException(
        status_code=404,
        detail="Payment not found"
    )
