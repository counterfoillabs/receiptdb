"""A local OpenAI-compatible server for tests: `/v1/chat/completions` answers with scripted JSON objects
(honouring `response_format`, or refusing `json_schema` when told to, as older servers do), and
`/v1/embeddings` embeds with the offline hash embedder. Served in-process through Starlette's TestClient,
which is an httpx.Client, so the providers under test make real HTTP requests to it."""

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from receiptdb import HashEmbedder


def compat_app(replies: list, *, json_schema: bool = True, model_served: str | None = None) -> FastAPI:
    app = FastAPI()
    app.state.requests = []
    app.state.replies = list(replies)
    embedder = HashEmbedder("hash-bow@v1", dim=64)

    @app.post("/v1/chat/completions")
    async def chat(request: Request):
        body = await request.json()
        app.state.requests.append(body)
        fmt = (body.get("response_format") or {}).get("type")
        if fmt == "json_schema" and not json_schema:
            return JSONResponse({"error": {"message": "response_format json_schema is not supported"}}, status_code=400)
        reply = app.state.replies.pop(0)
        if reply == "content_filter":
            return {"model": body["model"], "choices": [{"finish_reason": "content_filter",
                                                        "message": {"role": "assistant", "content": None}}]}
        import json
        text = reply if isinstance(reply, str) else json.dumps(reply)
        return {"model": model_served or body["model"],
                "choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": text}}]}

    @app.post("/v1/embeddings")
    async def embeddings(request: Request):
        body = await request.json()
        app.state.requests.append(body)
        texts = body["input"] if isinstance(body["input"], list) else [body["input"]]
        return {"model": body["model"], "data": [{"index": i, "embedding": embedder.embed(t)} for i, t in enumerate(texts)]}

    return app
