from datetime import datetime, timezone
import json

from sqlalchemy import (
    Column, ForeignKey, Integer, MetaData, Table, Text, select,
)
from sqlalchemy.exc import IntegrityError


class ExecutionStore:
    def __init__(self, engine):
        self.engine = engine
        metadata = MetaData()
        self.dispatches = Table(
            "ap_maestro_dispatches", metadata,
            Column("message_id", Text, primary_key=True),
            Column("payload_json", Text, nullable=False),
            Column("created_at", Text, nullable=False),
        )
        self.executions = Table(
            "ap_maestro_executions", metadata,
            Column(
                "message_id", Text,
                ForeignKey("ap_maestro_dispatches.message_id"),
                primary_key=True,
            ),
            Column("worker_id", Text, primary_key=True),
            Column("connection_id", Text, nullable=False),
            Column("status", Text, nullable=False),
            Column("attempts", Integer, nullable=False),
            Column("result_json", Text),
            Column("error", Text),
            Column("updated_at", Text, nullable=False),
        )
        self.metadata = metadata

    def initialize(self):
        self.metadata.create_all(self.engine)
        self.interrupt("Scheduler restarted before acknowledgement")

    def create(self, message_id, payload_json, targets):
        now = datetime.now(timezone.utc).isoformat()
        with self.engine.begin() as connection:
            try:
                connection.execute(self.dispatches.insert().values(
                    message_id=message_id,
                    payload_json=payload_json,
                    created_at=now,
                ))
            except IntegrityError as exc:
                raise ValueError("message_id already exists") from exc
            rows = [
                {
                    "message_id": message_id,
                    "worker_id": worker_id,
                    "connection_id": connection_id,
                    "status": "pending" if supported else "failed",
                    "attempts": 1,
                    "error": (
                        None if supported else
                        "Worker does not support durable dispatch"
                    ),
                    "updated_at": now,
                }
                for worker_id, connection_id, supported in targets
            ]
            if rows:
                connection.execute(self.executions.insert(), rows)

    def acknowledge(
        self, message_id, worker_id, connection_id,
        status, result=None, error=None,
    ):
        result_json = json.dumps(result, allow_nan=False)
        with self.engine.begin() as connection:
            connection.execute(
                self.executions.update().where(
                    self.executions.c.message_id == message_id,
                    self.executions.c.worker_id == worker_id,
                    self.executions.c.connection_id == connection_id,
                    self.executions.c.status.in_(("pending", "unknown")),
                ).values(
                    status=status,
                    result_json=result_json,
                    error=error,
                    updated_at=datetime.now(timezone.utc).isoformat(),
                )
            )

    def interrupt(self, reason, *, connection_id=None, message_id=None):
        statement = self.executions.update().where(
            self.executions.c.status == "pending"
        )
        if connection_id is not None:
            statement = statement.where(
                self.executions.c.connection_id == connection_id
            )
        if message_id is not None:
            statement = statement.where(
                self.executions.c.message_id == message_id
            )
        with self.engine.begin() as connection:
            connection.execute(statement.values(
                status="unknown", error=reason,
                updated_at=datetime.now(timezone.utc).isoformat(),
            ))

    def read(self, message_id):
        with self.engine.connect() as connection:
            dispatch = connection.execute(
                select(self.dispatches).where(
                    self.dispatches.c.message_id == message_id
                )
            ).mappings().first()
            if dispatch is None:
                return None
            executions = connection.execute(
                select(self.executions).where(
                    self.executions.c.message_id == message_id
                ).order_by(self.executions.c.worker_id)
            ).mappings().all()
        return {
            "message_id": dispatch["message_id"],
            "payload": json.loads(dispatch["payload_json"]),
            "created_at": dispatch["created_at"],
            "executions": [
                {
                    "worker_id": execution["worker_id"],
                    "status": execution["status"],
                    "attempts": execution["attempts"],
                    "result": (
                        json.loads(execution["result_json"])
                        if execution["result_json"] is not None else None
                    ),
                    "error": execution["error"],
                    "updated_at": execution["updated_at"],
                }
                for execution in executions
            ],
        }
