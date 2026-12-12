"""Storage node: stores blobs on local disk, addressed by blob id.

Run: NODE_ID=a DATA_DIR=data/a uvicorn mini_s3.node:app --port 9001
"""

import asyncio
import hashlib
import os
import re
import signal
import tempfile
import time

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.concurrency import run_in_threadpool

NODE_ID = os.environ.get("NODE_ID", "node")
DATA_DIR = os.environ.get("DATA_DIR", f"data/{NODE_ID}")
BLOB_ID = re.compile(r"^[0-9a-f]{32}$")

os.makedirs(DATA_DIR, exist_ok=True)
app = FastAPI(title=f"mini-s3 node {NODE_ID}")

# Fault switches for the on-call eval, flipped with signals so a fault lives exactly as long
# as this process does (a restart clears it):
#   SIGUSR1: slow. Every request waits SLOW_SECONDS first, like a node on a failing disk.
#   SIGUSR2: unreachable. Requests hang until the caller gives up, like a network partition:
#            the process keeps running, but nothing gets through.
SLOW_SECONDS, UNREACHABLE_SECONDS = 0.3, 3600
_delay = 0.0


def _set_delay(seconds):
    def handler(signum, frame):
        global _delay
        _delay = seconds
    return handler


signal.signal(signal.SIGUSR1, _set_delay(SLOW_SECONDS))
signal.signal(signal.SIGUSR2, _set_delay(UNREACHABLE_SECONDS))


@app.middleware("http")
async def injected_delay(request: Request, call_next):
    if _delay:
        await asyncio.sleep(_delay)
    return await call_next(request)


def _path(blob_id):
    if not BLOB_ID.match(blob_id):
        raise HTTPException(400, "Invalid blob id")
    return os.path.join(DATA_DIR, blob_id)


@app.get("/health")
def health():
    # os.scandir reuses directory-listing metadata, so this stays cheap with many blobs.
    blobs = size = 0
    with os.scandir(DATA_DIR) as entries:
        for e in entries:
            if BLOB_ID.match(e.name):
                try:
                    size += e.stat().st_size
                except FileNotFoundError:  # deleted while we were counting
                    continue
                blobs += 1
    return {"node_id": NODE_ID, "blobs": blobs, "bytes": size}


@app.get("/blobs")
def list_blobs():
    """Every blob on this node with its age in seconds (used to find orphaned copies)."""
    now, out = time.time(), []
    with os.scandir(DATA_DIR) as entries:
        for e in entries:
            if BLOB_ID.match(e.name):
                try:
                    out.append({"id": e.name, "age": round(now - e.stat().st_mtime, 1)})
                except FileNotFoundError:
                    continue
    return out


@app.get("/scrub")
def scrub():
    """Read every blob on disk and return its SHA-256, so the gateway can check each copy
    against the checksum in its metadata. Reads everything, so it's slow on a big node."""
    out = {}
    with os.scandir(DATA_DIR) as entries:
        for e in entries:
            if BLOB_ID.match(e.name):
                try:
                    with open(e.path, "rb") as f:
                        out[e.name] = hashlib.sha256(f.read()).hexdigest()
                except FileNotFoundError:
                    continue
    return out


@app.put("/blobs/{blob_id}", status_code=201)
async def put_blob(blob_id: str, request: Request):
    path = _path(blob_id)
    data = await request.body()
    expected = request.headers.get("x-checksum")
    actual = hashlib.sha256(data).hexdigest()
    if expected and expected != actual:
        raise HTTPException(422, "Checksum mismatch: data was corrupted in transit")
    # fsync blocks, so run it off the event loop to keep serving other requests.
    await run_in_threadpool(_write_atomic, path, data)
    return {"blob_id": blob_id, "checksum": actual, "size": len(data)}


def _write_atomic(path, data):
    """Write to a temp file then rename, so a crash never leaves a half-written blob."""
    fd, tmp = tempfile.mkstemp(dir=DATA_DIR, prefix=".tmp-")
    with os.fdopen(fd, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


@app.get("/blobs/{blob_id}")
def get_blob(blob_id: str):
    try:
        with open(_path(blob_id), "rb") as f:
            data = f.read()
    except FileNotFoundError:
        raise HTTPException(404, "Blob not found") from None
    return Response(data, media_type="application/octet-stream",
                    headers={"x-checksum": hashlib.sha256(data).hexdigest()})


@app.delete("/blobs/{blob_id}")
def delete_blob(blob_id: str):
    try:
        os.remove(_path(blob_id))
    except FileNotFoundError:
        pass  # already gone; deletes are idempotent
    return {"deleted": blob_id}
