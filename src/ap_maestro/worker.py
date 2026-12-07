import asyncio
import json
import logging
import os
import socket

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed


logger = logging.getLogger(__name__)


async def main(
    scheduler_url=None, handle_message=None, worker_id=None,
    api_token=None,
):
    if api_token is None:
        api_token = os.environ.get("AP_MAESTRO_API_TOKEN")
    if not isinstance(api_token, str) or not api_token.strip():
        raise ValueError(
            "API token is required; set "
            "AP_MAESTRO_API_TOKEN or api_token"
        )
    if scheduler_url is None:
        scheduler_url = os.environ["SCHEDULER_URL"]
    if worker_id is None:
        worker_id = socket.gethostname()
    async for websocket in connect(
        scheduler_url,
        additional_headers={
            "Authorization": f"Bearer {api_token}"
        },
    ):
        try:
            await websocket.send(json.dumps({
                "event": "worker.ready",
                "worker": worker_id,
            }))
            async for message in websocket:
                if handle_message is None:
                    print(f"Received: {message}", flush=True)
                else:
                    await handle_message(json.loads(message))
        except ConnectionClosed as exc:
            if exc.rcvd is not None and exc.rcvd.code == 1008:
                raise RuntimeError(
                    f"Worker registration rejected: {exc.rcvd.reason}"
                ) from exc
            logger.warning(
                "Worker %s disconnected; reconnecting: %s",
                worker_id,
                exc,
            )
            continue
        else:
            logger.info(
                "Worker %s connection closed; reconnecting",
                worker_id,
            )


if __name__ == "__main__":
    asyncio.run(main())
