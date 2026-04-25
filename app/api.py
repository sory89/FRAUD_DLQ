import json
import logging
import time
from pathlib import Path

from fastapi import FastAPI, Form, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from .config import KAFKA_BOOTSTRAP, TOPIC_TRANSACTIONS
from .db import (
    delete_dlq,
    dlq_counts,
    false_positive,
    fraud_counts,
    get_dlq,
    get_fraud,
    init_db,
    list_dlq,
    list_fraud,
    mark_replayed,
    resolve_fraud,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [api] %(message)s")
log = logging.getLogger("api")

BASE_DIR  = Path(__file__).resolve().parent
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))

app = FastAPI(title="Fraud & DLQ Review")

_producer: KafkaProducer | None = None


def get_producer() -> KafkaProducer:
    global _producer
    if _producer is not None:
        return _producer
    for _ in range(15):
        try:
            _producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: str(k).encode("utf-8") if k else None,
                acks="all",
            )
            return _producer
        except NoBrokersAvailable:
            time.sleep(2)
    raise RuntimeError("Kafka unavailable")


@app.on_event("startup")
def _startup():
    init_db()
    log.info("DB initialised")


# ── Fraud events UI ───────────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
def fraud_index(request: Request, status: str | None = Query(default=None)):
    return templates.TemplateResponse("fraud_index.html", {
        "request":       request,
        "rows":          list_fraud(status=status),
        "counts":        fraud_counts(),
        "status_filter": status or "all",
    })


@app.get("/fraud/{event_id}", response_class=HTMLResponse)
def fraud_detail(request: Request, event_id: int):
    row = get_fraud(event_id)
    if not row:
        raise HTTPException(404, "Not found")
    return templates.TemplateResponse("fraud_detail.html", {"request": request, "row": row})


@app.post("/fraud/{event_id}/resolve")
def fraud_resolve(event_id: int, notes: str = Form(default="")):
    if not get_fraud(event_id):
        raise HTTPException(404, "Not found")
    resolve_fraud(event_id, notes)
    return RedirectResponse(url="/", status_code=303)


@app.post("/fraud/{event_id}/false-positive")
def fraud_false_positive(event_id: int, notes: str = Form(default="")):
    if not get_fraud(event_id):
        raise HTTPException(404, "Not found")
    false_positive(event_id, notes)
    return RedirectResponse(url="/", status_code=303)


# ── DLQ UI ────────────────────────────────────────────────────────────────────

@app.get("/dlq", response_class=HTMLResponse)
def dlq_index(request: Request, status: str | None = Query(default=None)):
    return templates.TemplateResponse("dlq_index.html", {
        "request":       request,
        "rows":          list_dlq(status=status),
        "counts":        dlq_counts(),
        "status_filter": status or "all",
    })


@app.get("/dlq/{msg_id}", response_class=HTMLResponse)
def dlq_detail(request: Request, msg_id: int):
    row = get_dlq(msg_id)
    if not row:
        raise HTTPException(404, "Not found")
    try:
        row["payload"] = json.dumps(json.loads(row["payload"]), indent=2)
    except Exception:
        pass
    return templates.TemplateResponse("dlq_detail.html", {"request": request, "row": row})


@app.post("/dlq/{msg_id}/replay")
def dlq_replay(msg_id: int, edited_payload: str | None = Form(default=None)):
    row = get_dlq(msg_id)
    if not row:
        raise HTTPException(404, "Not found")

    payload_str = edited_payload if edited_payload is not None else row["payload"]
    try:
        payload = json.loads(payload_str)
    except json.JSONDecodeError as e:
        raise HTTPException(400, f"Invalid JSON: {e}")

    get_producer().send(TOPIC_TRANSACTIONS, key=row.get("message_key"), value=payload)
    get_producer().flush()
    mark_replayed(msg_id)
    log.info("Replayed DLQ id=%s → %s", msg_id, TOPIC_TRANSACTIONS)
    return RedirectResponse(url=f"/dlq/{msg_id}", status_code=303)


@app.post("/dlq/{msg_id}/delete")
def dlq_delete(msg_id: int):
    if not get_dlq(msg_id):
        raise HTTPException(404, "Not found")
    delete_dlq(msg_id)
    return RedirectResponse(url="/dlq", status_code=303)


# ── JSON API ──────────────────────────────────────────────────────────────────

@app.get("/api/fraud")
def api_fraud(status: str | None = None, limit: int = 200):
    return JSONResponse({"counts": fraud_counts(), "events": list_fraud(status, limit)})


@app.get("/api/dlq")
def api_dlq(status: str | None = None, limit: int = 200):
    return JSONResponse({"counts": dlq_counts(), "messages": list_dlq(status, limit)})
