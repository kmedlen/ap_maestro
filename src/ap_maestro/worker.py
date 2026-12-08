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
    api_token=None, send_timeout=5,
):
    if api_token is None:
        api_token = os.environ.get("AP_MAESTRO_API_TOKEN")
    if not isinstance(api_token, str) or not api_token.strip():
        raise ValueError(
            "API token is required; set "
            "AP_MAESTRO_API_TOKEN or api_token"
        )
    if send_timeout <= 0:
        raise ValueError("send_timeout must be positive")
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
                "capabilities": ["dispatch.v1", "dispatch.v2"],
            }))
            async for message in websocket:
                try:
                    decoded = json.loads(message)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    if handle_message is not None:
                        raise
                    print(f"Received: {message}", flush=True)
                    continue
                if (
                    isinstance(decoded, dict)
                    and decoded.get("event") == "ap_maestro.dispatch"
                ):
                    message_id = decoded.get("message_id")
                    if (
                        not isinstance(message_id, str)
                        or not message_id.strip() or "payload" not in decoded
                    ):
                        raise ValueError("Invalid durable dispatch envelope")
                    attempt_id = decoded.get("attempt_id")
                    if "attempt_id" in decoded and (
                        not isinstance(attempt_id, str) or not attempt_id.strip()
                    ):
                        raise ValueError("Invalid durable attempt ID")
                    attempt = {} if attempt_id is None else {"attempt_id": attempt_id}
                    try:
                        if handle_message is None:
                            print(f"Received: {decoded['payload']}", flush=True)
                            result = None
                        else:
                            result = await handle_message(decoded["payload"])
                        acknowledgement = json.dumps({
                            "event": "ap_maestro.completed",
                            "message_id": message_id,
                            "result": result,
                            **attempt,
                        }, allow_nan=False)
                    except Exception as exc:
                        try:
                            await asyncio.wait_for(websocket.send(json.dumps({
                                "event": "ap_maestro.failed",
                                "message_id": message_id,
                                "error": f"{type(exc).__name__}: {exc}",
                                **attempt,
                            })), timeout=send_timeout)
                        except Exception:
                            logger.exception(
                                "Failed to acknowledge handler failure"
                            )
                            raise exc
                        if attempt_id is not None:
                            logger.warning(
                                "Execution %s attempt %s failed: %s",
                                message_id, attempt_id, exc,
                            )
                            continue
                        raise
                    await asyncio.wait_for(
                        websocket.send(acknowledgement), timeout=send_timeout
                    )
                elif handle_message is None:
                    print(f"Received: {message}", flush=True)
                else:
                    await handle_message(decoded)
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
