"""A small embedding server that is slow to start and safe to fork.

It does all of its start-up work before it opens its port, so an answer from
/ready means the next /embed is fast. A fork of its machine starts with all of
that done.

What a fork must not inherit as a wrong answer (host name, address, boot id) is
read on each request and never kept. What a fork must inherit so that it can be
told from a cold start (the marker and the counter) lives only in memory.
"""

import asyncio
import fcntl
import gc
import os
import pathlib
import secrets
import socket
import struct
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Annotated

STARTED = time.monotonic()

import torch  # noqa: E402  The clock above has to see these imports: they are part of a cold start.
import uvicorn  # noqa: E402
from fastapi import FastAPI, HTTPException  # noqa: E402
from pydantic import BaseModel, Field  # noqa: E402
from sentence_transformers import SentenceTransformer  # noqa: E402

MODEL_NAME = "BAAI/bge-base-en-v1.5"
MODEL_DIR = os.environ.get("MODEL_DIR", "/models/bge-base-en-v1.5")
READY_FILE = pathlib.Path(os.environ.get("READY_FILE", "/run/ready"))
PORT = int(os.environ.get("PORT", "8080"))

SIOCGIFADDR = 0x8915

Text = Annotated[str, Field(min_length=1, max_length=8192)]


class EmbedRequest(BaseModel):
    input: Text | Annotated[list[Text], Field(min_length=1, max_length=64)]


class State:
    """What one process holds. A fork starts with a copy of all of it."""

    def __init__(self) -> None:
        # Random and only in memory: the same marker elsewhere means the memory was copied.
        self.marker = secrets.token_hex(16)
        self.counter = 0
        self.model: SentenceTransformer | None = None
        self.weights_bytes = 0
        self.start_seconds = 0.0
        # One worker thread, made and warmed before Ready. A pool that grew on demand
        # would have every fork start the same threads again and write that much more memory.
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="embed")


state = State()


def embed(texts: list[str]) -> list[list[float]]:
    assert state.model is not None
    return state.model.encode(texts, normalize_embeddings=True, show_progress_bar=False).tolist()


def touch_weights(model: SentenceTransformer) -> int:
    """Reads every weight and returns their size in bytes.

    Weights can be mapped from their file and not be in memory until they are used.
    A point taken then would leave each fork to read them for itself.
    """
    size = 0
    with torch.inference_mode():
        for tensor in [*model.parameters(), *model.buffers()]:
            tensor.sum().item()
            size += tensor.numel() * tensor.element_size()
    return size


def load() -> None:
    model = SentenceTransformer(MODEL_DIR, device="cpu", local_files_only=True)
    model.eval()
    state.weights_bytes = touch_weights(model)
    state.model = model
    # The warm-up runs in the thread that will serve, so its thread-local buffers exist too.
    state.pool.submit(embed, ["warm up"]).result()
    state.start_seconds = time.monotonic() - STARTED


def address() -> str | None:
    """The machine's own IPv4 address now. A fork has another one than its source."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        for _, name in socket.if_nameindex():
            if name == "lo":
                continue
            try:
                answer = fcntl.ioctl(s, SIOCGIFADDR, struct.pack("256s", name.encode()[:15]))
            except OSError:  # The interface has no IPv4 address.
                continue
            return socket.inet_ntoa(answer[20:24])
    return None


class CountRequests:
    """Counts every HTTP request. The event loop runs one at a time, so no lock is needed."""

    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] == "http":
            state.counter += 1
        await self.app(scope, receive, send)


app = FastAPI(title="vxlet model server", docs_url=None, redoc_url=None, openapi_url=None)
app.add_middleware(CountRequests)


@app.get("/ready")
async def ready() -> dict:
    if state.model is None:
        raise HTTPException(503, "the model is not loaded")
    return {"ready": True, "weights_bytes": state.weights_bytes, "start_seconds": state.start_seconds}


@app.get("/marker")
async def marker() -> dict:
    return {
        "marker": state.marker,
        "counter": state.counter,
        "hostname": socket.gethostname(),
        "ip": address(),
        "pid": os.getpid(),
        "boot_id": pathlib.Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
    }


@app.post("/embed")
async def post_embed(request: EmbedRequest) -> dict:
    if state.model is None:
        raise HTTPException(503, "the model is not loaded")
    texts = [request.input] if isinstance(request.input, str) else request.input
    vectors = await asyncio.get_running_loop().run_in_executor(state.pool, embed, texts)
    return {"model": MODEL_NAME, "dimensions": len(vectors[0]), "embeddings": vectors}


@app.post("/freeze")
async def freeze() -> dict:
    """Called once, just before a point is taken.

    A collection writes to the header of every object it looks at. After gc.freeze()
    the objects that exist now are no longer looked at, so a fork keeps sharing their
    pages. Reference counts are still written, so sharing goes down as a fork works.
    """
    collected = gc.collect()
    gc.freeze()
    return {"collected": collected, "frozen": gc.get_freeze_count()}


def main() -> None:
    # A restart in the same machine must not look ready before it is.
    READY_FILE.unlink(missing_ok=True)
    load()
    READY_FILE.write_text("ready\n")
    # Every address, never one by name: a fork's address differs from its source's.
    # No access log: a line per request would write memory that forks share.
    uvicorn.run(app, host="0.0.0.0", port=PORT, access_log=False, log_level="warning", timeout_graceful_shutdown=2)


if __name__ == "__main__":
    main()
