from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from starlette.responses import JSONResponse, Response


def attach_status_routes(mcp):
    @mcp.custom_route("/health", methods=["GET"])
    async def health(_):
        return JSONResponse({"status": "ok"})

    @mcp.custom_route("/metrics", methods=["GET"])
    async def metrics(_):
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
