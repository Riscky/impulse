import asyncio
import base64
import json
import os
import socket

import aiohttp

from app.lock.lock import Lock
from app.logging import logger

# TODO: fix overly broad exception handling

# See https://developer.hashicorp.com/consul/docs/automate/application-leader-election
# token: CONSUL_HTTP_TOKEN

# For each client trying to acquire the lock:
# -   Create a session associated with the client node.
# -   Acquire the lock on the designated key in the KV store using the acquire parameter.
# -   Watch the KV key to verify if the lock was released. If no lock is present, try to acquire a lock.

# For the client that acquires the lock:
# -   Periodically, renew the session to avoid expiration.
# -   Optionally, release the lock.

# For other services:
# -   Watch the KV key to verify there is at least one process holding the lock.
class ConsulLock(Lock):
    """
    Lock implementation using Consul for distributed locking. This class provides methods to
    acquire, release, and check the status of a lock stored in Consul.
    """

    SESSION_TTL = 30
    HEARTBEAT_SEC = 10
    MAX_HEARTBEAT_FAILURES = 3

    def __init__(
        self,
        lock_key: str,
        host: str,
        port: int,
        scheme: str,
        token: str | None,
        dc: str | None,
    ):
        self.lock_key = lock_key.lstrip("/")
        self.session_id: str | None = None
        self._active = False
        self._heartbeat_task: asyncio.Task | None = None
        self._heartbeat_failures = 0
        self._hostname = socket.gethostname()
        self._pid = os.getpid()

        self.http_session = aiohttp.ClientSession(f"{scheme}://{host}:{port}", headers={"X-Consul-Token": token} if token else None)

        self._dc = dc

    async def acquire_lock(self) -> bool:
        """
        Attempt to acquire the lock.

        Returns:
            True if lock was successfully acquired, False otherwise.
        """
        if self._active and self.session_id:
            return True

        # Create a session associated with the client node.
        session_id = await self._create_session()
        if not session_id:
            return False
        self.session_id = session_id

        # Acquire the lock on the designated key in the KV store using the acquire parameter.
        if not await self._acquire_lock(session_id):
            return False

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            logger.warning("Event loop not running; Consul session cannot be renewed")

        self._active = True
        self._heartbeat_task = loop.create_task(self._heartbeat())
        return True

    async def _create_session(self) -> str | None:
        """
        Create a new session in Consul.

        Returns:
            The session ID if created successfully, None otherwise.
        """
        try:
            data = {
                "Name": f"IMPulse primary ({self._hostname}:{self._pid})",
                "TTL": f"{self.SESSION_TTL}s",
                "Behavior": "release",
                # Since we use a heartbeat to renew the session, we can set LockDelay to 0s to avoid
                # waiting before another client can acquire the lock.
                "LockDelay": "0s",
            }
            params = {"dc": self._dc} if self._dc else None
            request = await self.http_session.put("/v1/session/create", json=data, params=params)

            session_id = (await request.json()).get("ID")
            if not session_id:
                logger.error("Could not create Consul session")
                return None

            return session_id
        except Exception as error:  # noqa: BLE001
            logger.error(f"Consul session creation failed: {error}")
            return None

    async def _acquire_lock(self, session_id: str) -> bool:
        """
        Attempt to acquire the lock using the provided session ID.

        Args:
            session_id: The ID of the session to use for acquiring the lock.

        Returns:
            True if lock was successfully acquired, False otherwise.
        """
        try:
            data = {
                "Node": self._hostname,
                "PID": str(self._pid),
            }
            params = {"acquire": session_id, "dc": self._dc} if self._dc else {"acquire": session_id}
            request = await self.http_session.put(f"/v1/kv/{self.lock_key}", json=data, params=params)

            request_data = await request.text()

            if request_data != "true":
                logger.error("Could not acquire Consul lock")
                return False

            logger.debug("Consul lock acquired")
            return True
        except Exception as error:  # noqa: BLE001
            logger.error(f"Consul lock acquisition failed: {error}")
            return False

    async def can_take_over_lock(self) -> bool:
        """
        Check if we can immediately take over the lock. This is the case if the lock is not
        currently held by any instance or if the current lock holder's session has expired.
        """
        return not await self.is_locked()

    async def get_lock_info(self) -> tuple[str | None, str | None]:
        """
        Get information about the current lock holder.

        Returns:
            Tuple of (hostname, pid) or (None, None) if not available.
        """
        record = await self._get_lock_record()

        if not record:
            return None, None

        try:
            raw = record.get("Value")
            value = json.loads(base64.b64decode(raw).decode()) if isinstance(raw, str) else raw
            hostname = value.get("Node")
            pid = value.get("PID")
            return hostname, pid
        except (AttributeError, KeyError, TypeError, ValueError, UnicodeDecodeError):
            return None, None

    async def is_locked(self) -> bool:
        """
        Check if the lock is currently held by any instance.

        Returns:
            True if lock exists
        """

        record = await self._get_lock_record()
        return bool(record and record.get("Session"))

    # Optionally, release the lock.
    async def release_lock(self):
        """Release the lock and stop heartbeat."""

        task = self._heartbeat_task
        self._active = False
        self._heartbeat_task = None
        if task:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        session_id = self.session_id
        self.session_id = None
        if not session_id:
            return

        try:
            data = {
                "Node": self._hostname,
                "PID": str(self._pid),
            }

            params = params={"release": session_id, "dc": self._dc} if self._dc else {"release": session_id}

            await self.http_session.put(f"/v1/kv/{self.lock_key}", json=data, params=params)

        except Exception as error:  # noqa: BLE001
            logger.warning(f"Consul lock release failed: {error}")

        logger.info("Consul lock released")

    # Watch the KV key to verify there is at least one process holding the lock.
    # Watch the KV key to verify if the lock was released. If no lock is present, try to acquire a lock.
    # Other services that want to acquire the lock need to monitor it to check if the lock is released so they can try acquire the lock.
    async def wait_for_unlock(self):
        """Wait until the lock becomes available."""

        request = await self.http_session.get(f"/v1/kv/{self.lock_key}?index=1", params={"dc": self._dc} if self._dc else None)

        json_response = await request.json()
        index = json_response[0]["ModifyIndex"]

        # run a blocking query against the lock
        await self.http_session.get(f"/v1/kv/{self.lock_key}?index={index}", params={"dc": self._dc} if self._dc else None)


    # Lock holders need to monitor the lock because the session might get invalidated by an operator.
    async def _heartbeat(self):
        while self._active and self.session_id:
            try:
                await self.http_session.put(f"/v1/session/renew/{self.session_id}", params={"dc": self._dc} if self._dc else None)
                self._heartbeat_failures = 0
            except Exception as error:  # noqa: BLE001
                self._heartbeat_failures += 1
                logger.warning(
                    f"Consul session renewal failed: "
                    f"{self._heartbeat_failures}/{self.MAX_HEARTBEAT_FAILURES}: {error}"
                )
                if self._heartbeat_failures >= self.MAX_HEARTBEAT_FAILURES:
                    self._active = False
                    logger.error("Stepping down as primary server due to heartbeat failures")
                    break

            await asyncio.sleep(self.HEARTBEAT_SEC)

    async def _get_lock_record(self) -> dict | None:
        try:
            request = await self.http_session.get(f"/v1/kv/{self.lock_key}", params={"dc": self._dc} if self._dc else None)
            json_response = await request.json()
            return json_response[0] if json_response else None
        except Exception as error:  # noqa: BLE001
            logger.warning(f"Consul lock status check failed: {error}")
            return None
