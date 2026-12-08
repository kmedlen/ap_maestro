from datetime import datetime, timedelta, timezone
import json
from uuid import uuid4

from sqlalchemy import (
    Boolean, Column, Float, ForeignKey, Integer, MetaData, Table, Text,
    and_, select,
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
        self.retry_policies = Table(
            "ap_maestro_retry_policies", metadata,
            Column("message_id", Text, ForeignKey("ap_maestro_dispatches.message_id"), primary_key=True),
            Column("max_attempts", Integer, nullable=False),
            Column("retry_delay", Float, nullable=False),
            Column("idempotent", Boolean, nullable=False),
            Column("retry_unknown", Boolean, nullable=False),
        )
        self.execution_attempts = Table(
            "ap_maestro_execution_attempts", metadata,
            Column("message_id", Text, ForeignKey("ap_maestro_dispatches.message_id"), primary_key=True),
            Column("worker_id", Text, primary_key=True),
            Column("attempt_number", Integer, primary_key=True),
            Column("attempt_id", Text, nullable=False, unique=True),
            Column("connection_id", Text, nullable=False),
            Column("status", Text, nullable=False),
            Column("result_json", Text),
            Column("error", Text),
            Column("started_at", Text, nullable=False),
            Column("finished_at", Text),
            Column("next_retry_at", Text),
            Column("retry_state", Text, nullable=False),
        )
        self.deadline_policies = Table(
            "ap_maestro_deadline_policies", metadata,
            Column("message_id", Text, ForeignKey("ap_maestro_dispatches.message_id"), primary_key=True),
            Column("execution_timeout", Float, nullable=False),
        )
        self.attempt_deadlines = Table(
            "ap_maestro_attempt_deadlines", metadata,
            Column("attempt_id", Text, ForeignKey("ap_maestro_execution_attempts.attempt_id"), primary_key=True),
            Column("deadline_at", Text, nullable=False),
            Column("timed_out_at", Text),
        )
        self.metadata = metadata

    def initialize(self):
        self.metadata.create_all(self.engine)
        with self.engine.begin() as connection:
            missing = connection.execute(select(
                self.execution_attempts.c.attempt_id,
                self.execution_attempts.c.started_at,
                self.deadline_policies.c.execution_timeout,
            ).join(self.deadline_policies,
                self.execution_attempts.c.message_id == self.deadline_policies.c.message_id
            ).outerjoin(self.attempt_deadlines,
                self.execution_attempts.c.attempt_id == self.attempt_deadlines.c.attempt_id
            ).where(self.attempt_deadlines.c.attempt_id.is_(None))).mappings().all()
            for row in missing:
                connection.execute(self.attempt_deadlines.insert().values(
                    attempt_id=row["attempt_id"],
                    deadline_at=(datetime.fromisoformat(row["started_at"]) + timedelta(
                        seconds=row["execution_timeout"]
                    )).isoformat(),
                ))
        self.expire_due()
        self.interrupt("Scheduler restarted before acknowledgement")
        with self.engine.begin() as connection:
            rows = connection.execute(
                select(self.executions).join(
                    self.execution_attempts,
                    and_(
                        self.executions.c.message_id == self.execution_attempts.c.message_id,
                        self.executions.c.worker_id == self.execution_attempts.c.worker_id,
                        self.executions.c.attempts == self.execution_attempts.c.attempt_number,
                    ),
                ).where(self.executions.c.status != self.execution_attempts.c.status)
            ).mappings().all()
            for row in rows:
                self._finish_attempt(
                    connection, row["message_id"], row["worker_id"], row["attempts"],
                    row["status"], row["result_json"], row["error"], row["updated_at"],
                )

    def create(
        self, message_id, payload_json, targets, *, retry_policy=None,
        execution_timeout=None,
    ):
        now = datetime.now(timezone.utc).isoformat()
        deadline_at = None
        if execution_timeout is not None:
            deadline_at = (datetime.fromisoformat(now) + timedelta(
                seconds=execution_timeout
            )).isoformat()
            if retry_policy is None:
                retry_policy = {
                    "max_attempts": 1, "retry_delay": 5,
                    "idempotent": False, "retry_unknown": False,
                }
        attempt_ids = {}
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
                        ("Worker does not support dispatch.v2 deadlines"
                         if execution_timeout is not None else
                         "Worker does not support dispatch.v2 retries" if retry_policy
                         else "Worker does not support durable dispatch")
                    ),
                    "updated_at": now,
                }
                for worker_id, connection_id, supported in targets
            ]
            if rows:
                connection.execute(self.executions.insert(), rows)
            if retry_policy is not None:
                connection.execute(self.retry_policies.insert().values(
                    message_id=message_id, **retry_policy
                ))
                attempts = []
                for row in rows:
                    attempt_id = str(uuid4())
                    attempt_ids[row["worker_id"]] = attempt_id
                    attempts.append({
                        "message_id": message_id, "worker_id": row["worker_id"],
                        "attempt_number": 1, "attempt_id": attempt_id,
                        "connection_id": row["connection_id"], "status": row["status"],
                        "error": row["error"], "started_at": now,
                        "finished_at": now if row["status"] == "failed" else None,
                        "retry_state": "waiting" if row["status"] == "pending" else "not_retryable",
                    })
                if attempts:
                    connection.execute(self.execution_attempts.insert(), attempts)
                if execution_timeout is not None:
                    connection.execute(self.deadline_policies.insert().values(
                        message_id=message_id, execution_timeout=execution_timeout,
                    ))
                    if attempts:
                        connection.execute(self.attempt_deadlines.insert(), [
                            {"attempt_id": row["attempt_id"], "deadline_at": deadline_at}
                            for row in attempts
                        ])
        return attempt_ids

    def _finish_attempt(
        self, connection, message_id, worker_id, attempt_number,
        status, result_json, error, now,
    ):
        policy = connection.execute(select(self.retry_policies).where(
            self.retry_policies.c.message_id == message_id
        )).mappings().first()
        if policy is None:
            return
        next_retry_at = None
        if status == "completed":
            retry_state = "completed"
        elif status == "pending":
            retry_state = "waiting"
        elif status == "unknown" and not policy["retry_unknown"]:
            retry_state = "not_retryable"
        elif attempt_number >= policy["max_attempts"]:
            retry_state = "exhausted"
        else:
            retry_state = "scheduled"
            next_retry_at = (
                datetime.fromisoformat(now) + timedelta(seconds=policy["retry_delay"])
            ).isoformat()
        connection.execute(self.execution_attempts.update().where(
            self.execution_attempts.c.message_id == message_id,
            self.execution_attempts.c.worker_id == worker_id,
            self.execution_attempts.c.attempt_number == attempt_number,
        ).values(
            status=status, result_json=result_json, error=error,
            finished_at=None if status == "pending" else now,
            next_retry_at=next_retry_at, retry_state=retry_state,
        ))

    def acknowledge(
        self, message_id, worker_id, connection_id,
        status, result=None, error=None, attempt_id=None,
    ):
        result_json = json.dumps(result, allow_nan=False)
        now = datetime.now(timezone.utc).isoformat()
        conditions = (
            self.executions.c.message_id == message_id,
            self.executions.c.worker_id == worker_id,
            self.executions.c.connection_id == connection_id,
            self.executions.c.status.in_(("pending", "unknown")),
        )
        with self.engine.begin() as connection:
            row = connection.execute(select(self.executions).where(
                *conditions
            )).mappings().first()
            if row is None:
                return
            policy = connection.execute(select(self.retry_policies).where(
                self.retry_policies.c.message_id == message_id
            )).mappings().first()
            if policy is not None:
                attempt = connection.execute(select(self.execution_attempts).where(
                    self.execution_attempts.c.message_id == message_id,
                    self.execution_attempts.c.worker_id == worker_id,
                    self.execution_attempts.c.attempt_number == row["attempts"],
                )).mappings().first()
                if attempt_id is None or attempt_id != attempt["attempt_id"]:
                    return
                deadline = connection.execute(select(self.attempt_deadlines).where(
                    self.attempt_deadlines.c.attempt_id == attempt_id
                )).mappings().first()
                if (
                    deadline is not None and row["status"] == "pending"
                    and deadline["timed_out_at"] is None and deadline["deadline_at"] <= now
                ):
                    self._expire_attempt(connection, row, attempt_id, now)
            connection.execute(self.executions.update().where(*conditions).values(
                status=status, result_json=result_json, error=error, updated_at=now,
            ))
            self._finish_attempt(
                connection, message_id, worker_id, row["attempts"],
                status, result_json, error, now,
            )

    def interrupt(self, reason, *, connection_id=None, message_id=None):
        conditions = [self.executions.c.status == "pending"]
        if connection_id is not None:
            conditions.append(self.executions.c.connection_id == connection_id)
        if message_id is not None:
            conditions.append(self.executions.c.message_id == message_id)
        now = datetime.now(timezone.utc).isoformat()
        with self.engine.begin() as connection:
            rows = connection.execute(select(self.executions).where(
                *conditions
            )).mappings().all()
            connection.execute(self.executions.update().where(*conditions).values(
                status="unknown", error=reason, updated_at=now,
            ))
            for row in rows:
                self._finish_attempt(
                    connection, row["message_id"], row["worker_id"], row["attempts"],
                    "unknown", row["result_json"], reason, now,
                )

    def _expire_attempt(self, connection, row, attempt_id, now):
        changed = connection.execute(self.executions.update().where(
            self.executions.c.message_id == row["message_id"],
            self.executions.c.worker_id == row["worker_id"],
            self.executions.c.attempts == row["attempts"],
            self.executions.c.status == "pending",
        ).values(
            status="unknown", error="Execution deadline exceeded", updated_at=now,
        ))
        if changed.rowcount != 1:
            return
        connection.execute(self.attempt_deadlines.update().where(
            self.attempt_deadlines.c.attempt_id == attempt_id,
            self.attempt_deadlines.c.timed_out_at.is_(None),
        ).values(timed_out_at=now))
        self._finish_attempt(
            connection, row["message_id"], row["worker_id"], row["attempts"],
            "unknown", row["result_json"], "Execution deadline exceeded", now,
        )

    def expire_due(self):
        now = datetime.now(timezone.utc).isoformat()
        with self.engine.begin() as connection:
            rows = connection.execute(select(
                self.executions, self.execution_attempts.c.attempt_id,
            ).join(self.execution_attempts, and_(
                self.executions.c.message_id == self.execution_attempts.c.message_id,
                self.executions.c.worker_id == self.execution_attempts.c.worker_id,
                self.executions.c.attempts == self.execution_attempts.c.attempt_number,
            )).join(self.attempt_deadlines,
                self.execution_attempts.c.attempt_id == self.attempt_deadlines.c.attempt_id
            ).where(
                self.executions.c.status == "pending",
                self.attempt_deadlines.c.deadline_at <= now,
                self.attempt_deadlines.c.timed_out_at.is_(None),
            )).mappings().all()
            for row in rows:
                self._expire_attempt(connection, row, row["attempt_id"], now)

    def reconcile_connections(self, live_connections):
        live_connections = set(live_connections)
        with self.engine.connect() as connection:
            rows = connection.execute(select(self.executions.c.connection_id).join(
                self.retry_policies,
                self.executions.c.message_id == self.retry_policies.c.message_id,
            ).where(self.executions.c.status == "pending")).all()
        for (connection_id,) in rows:
            if connection_id not in live_connections:
                self.interrupt("Worker connection no longer active", connection_id=connection_id)

    def due_retries(self):
        with self.engine.connect() as connection:
            rows = connection.execute(select(
                self.execution_attempts.c.message_id,
                self.execution_attempts.c.worker_id,
                self.execution_attempts.c.attempt_number,
            ).join(self.executions, and_(
                self.execution_attempts.c.message_id == self.executions.c.message_id,
                self.execution_attempts.c.worker_id == self.executions.c.worker_id,
                self.execution_attempts.c.attempt_number == self.executions.c.attempts,
            )).where(
                self.execution_attempts.c.retry_state == "scheduled",
                self.execution_attempts.c.next_retry_at <= datetime.now(timezone.utc).isoformat(),
                self.executions.c.status.in_(("failed", "unknown")),
            )).mappings().all()
        return [dict(row) for row in rows]

    def claim_retry(self, message_id, worker_id, previous_attempt, connection_id):
        now = datetime.now(timezone.utc).isoformat()
        with self.engine.begin() as connection:
            current = connection.execute(select(self.executions).where(
                self.executions.c.message_id == message_id,
                self.executions.c.worker_id == worker_id,
                self.executions.c.attempts == previous_attempt,
                self.executions.c.status.in_(("failed", "unknown")),
            )).mappings().first()
            if current is None:
                return None
            policy = connection.execute(select(self.retry_policies).where(
                self.retry_policies.c.message_id == message_id
            )).mappings().first()
            attempt = connection.execute(select(self.execution_attempts).where(
                self.execution_attempts.c.message_id == message_id,
                self.execution_attempts.c.worker_id == worker_id,
                self.execution_attempts.c.attempt_number == previous_attempt,
            )).mappings().first()
            if (
                policy is None or attempt is None
                or attempt["retry_state"] != "scheduled"
                or attempt["next_retry_at"] > now
                or previous_attempt >= policy["max_attempts"]
                or (current["status"] == "unknown" and not policy["retry_unknown"])
            ):
                return None
            changed = connection.execute(self.executions.update().where(
                self.executions.c.message_id == message_id,
                self.executions.c.worker_id == worker_id,
                self.executions.c.attempts == previous_attempt,
                self.executions.c.status.in_(("failed", "unknown")),
            ).values(
                attempts=previous_attempt + 1, connection_id=connection_id,
                status="pending", result_json=None, error=None, updated_at=now,
            ))
            if changed.rowcount != 1:
                return None
            attempt_id = str(uuid4())
            connection.execute(self.execution_attempts.insert().values(
                message_id=message_id, worker_id=worker_id,
                attempt_number=previous_attempt + 1, attempt_id=attempt_id,
                connection_id=connection_id, status="pending",
                started_at=now, retry_state="waiting",
            ))
            deadline_policy = connection.execute(select(self.deadline_policies).where(
                self.deadline_policies.c.message_id == message_id
            )).mappings().first()
            if deadline_policy is not None:
                deadline_at = (datetime.fromisoformat(now) + timedelta(
                    seconds=deadline_policy["execution_timeout"]
                )).isoformat()
                connection.execute(self.attempt_deadlines.insert().values(
                    attempt_id=attempt_id, deadline_at=deadline_at,
                ))
            payload = connection.execute(select(self.dispatches.c.payload_json).where(
                self.dispatches.c.message_id == message_id
            )).scalar_one()
        return {
            "event": "ap_maestro.dispatch", "message_id": message_id,
            "attempt_id": attempt_id, "payload": json.loads(payload),
        }

    def purge(self, cutoff):
        recent_or_pending = select(self.executions.c.message_id).where(
            (self.executions.c.status == "pending")
            | (self.executions.c.updated_at >= cutoff)
        )
        active_retries = select(self.executions.c.message_id).join(
            self.execution_attempts,
            and_(
                self.executions.c.message_id == self.execution_attempts.c.message_id,
                self.executions.c.worker_id == self.execution_attempts.c.worker_id,
                self.executions.c.attempts == self.execution_attempts.c.attempt_number,
            ),
        ).where(self.execution_attempts.c.retry_state.in_(("waiting", "scheduled")))
        with self.engine.begin() as connection:
            message_ids = connection.execute(select(self.dispatches.c.message_id).where(
                self.dispatches.c.created_at < cutoff,
                self.dispatches.c.message_id.not_in(recent_or_pending),
                self.dispatches.c.message_id.not_in(active_retries),
            )).scalars().all()
            for message_id in message_ids:
                attempts = select(self.execution_attempts.c.attempt_id).where(
                    self.execution_attempts.c.message_id == message_id
                )
                connection.execute(self.attempt_deadlines.delete().where(
                    self.attempt_deadlines.c.attempt_id.in_(attempts)
                ))
                for table in (
                    self.execution_attempts, self.executions, self.deadline_policies,
                    self.retry_policies, self.dispatches,
                ):
                    connection.execute(table.delete().where(table.c.message_id == message_id))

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
            policy = connection.execute(select(self.retry_policies).where(
                self.retry_policies.c.message_id == message_id
            )).mappings().first()
            history = []
            if policy is not None:
                history = connection.execute(select(self.execution_attempts).where(
                    self.execution_attempts.c.message_id == message_id
                ).order_by(self.execution_attempts.c.attempt_number)).mappings().all()
            deadline_policy = connection.execute(select(self.deadline_policies).where(
                self.deadline_policies.c.message_id == message_id
            )).mappings().first()
            deadlines = {}
            if deadline_policy is not None:
                deadline_rows = connection.execute(select(self.attempt_deadlines).join(
                    self.execution_attempts,
                    self.attempt_deadlines.c.attempt_id == self.execution_attempts.c.attempt_id,
                ).where(self.execution_attempts.c.message_id == message_id)).mappings().all()
                deadlines = {row["attempt_id"]: row for row in deadline_rows}
        record = {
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
        if policy is not None:
            record["retry_policy"] = {
                key: policy[key] for key in (
                    "max_attempts", "retry_delay", "idempotent", "retry_unknown"
                )
            }
            for execution in record["executions"]:
                attempts = [row for row in history if row["worker_id"] == execution["worker_id"]]
                latest = attempts[-1]
                execution["retry_state"] = latest["retry_state"]
                execution["next_retry_at"] = latest["next_retry_at"]
                execution["attempt_history"] = [
                    {
                        "attempt_number": row["attempt_number"],
                        "attempt_id": row["attempt_id"], "status": row["status"],
                        "result": json.loads(row["result_json"]) if row["result_json"] is not None else None,
                        "error": row["error"], "started_at": row["started_at"],
                        "finished_at": row["finished_at"],
                    }
                    for row in attempts
                ]
        if deadline_policy is not None:
            record["execution_timeout"] = deadline_policy["execution_timeout"]
            for execution in record["executions"]:
                for attempt in execution["attempt_history"]:
                    deadline = deadlines[attempt["attempt_id"]]
                    attempt["deadline_at"] = deadline["deadline_at"]
                    attempt["timed_out_at"] = deadline["timed_out_at"]
                latest = execution["attempt_history"][-1]
                execution["deadline_at"] = latest["deadline_at"]
                execution["timed_out_at"] = latest["timed_out_at"]
        return record
