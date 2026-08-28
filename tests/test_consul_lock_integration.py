"""Integration tests for app.lock.consul_lock using a real Consul server."""

import asyncio
import unittest.mock as mock
import uuid

import aiohttp
import pytest
import pytest_asyncio

from app.lock.consul_lock import ConsulLock


def _unique_key() -> str:
    return f"service/test/{uuid.uuid4().hex}"


def make_lock(consul_server, lock_key: str | None = None, **kwargs) -> ConsulLock:
    return ConsulLock(
        lock_key=lock_key or consul_server["lock_key"],
        host=consul_server["host"],
        port=consul_server["port"],
        scheme=consul_server["scheme"],
        token=consul_server["token"],
        dc=consul_server["datacenter"],
        **kwargs,
    )


@pytest.fixture
def test_lock_key() -> str:
    """Unique lock key scoped to a single test function."""
    return _unique_key()


@pytest_asyncio.fixture
async def lock_a(consul_server, test_lock_key):
    lock = make_lock(consul_server, lock_key=test_lock_key)
    yield lock
    await lock.release_lock()
    await lock.http_session.close()


@pytest_asyncio.fixture
async def lock_b(consul_server, test_lock_key):
    lock = make_lock(consul_server, lock_key=test_lock_key)
    yield lock
    await lock.release_lock()
    await lock.http_session.close()


class TestConsulLockIntegrationAcquire:
    @pytest.mark.asyncio
    async def test_acquire_lock_succeeds(self, lock_a):
        result = await lock_a.acquire_lock()
        assert result is True
        assert lock_a.session_id is not None
        assert lock_a._heartbeat_task is not None

    @pytest.mark.asyncio
    async def test_acquire_lock_idempotent_when_already_held(self, lock_a):
        await lock_a.acquire_lock()
        session_before = lock_a.session_id
        result = await lock_a.acquire_lock()
        assert result is True
        assert lock_a.session_id == session_before

    @pytest.mark.asyncio
    async def test_second_lock_cannot_acquire_while_first_holds(self, lock_a, lock_b):
        await lock_a.acquire_lock()
        result = await lock_b.acquire_lock()
        assert result is False

    @pytest.mark.asyncio
    async def test_lock_is_locked_when_held(self, lock_a):
        await lock_a.acquire_lock()
        assert await lock_a.is_locked() is True

    @pytest.mark.asyncio
    async def test_can_take_over_lock_false_when_held(self, lock_a, lock_b):
        await lock_a.acquire_lock()
        assert await lock_b.can_take_over_lock() is False

    @pytest.mark.asyncio
    async def test_get_lock_info_returns_holder_info(self, lock_a):
        await lock_a.acquire_lock()
        hostname, pid = await lock_a.get_lock_info()
        assert hostname == lock_a._hostname
        assert pid == str(lock_a._pid)


class TestConsulLockIntegrationRelease:
    @pytest.mark.asyncio
    async def test_release_lock_allows_second_to_acquire(self, lock_a, lock_b):
        await lock_a.acquire_lock()
        await lock_a.release_lock()

        result = await lock_b.acquire_lock()
        assert result is True

    @pytest.mark.asyncio
    async def test_release_clears_state(self, lock_a):
        await lock_a.acquire_lock()
        await lock_a.release_lock()

        assert lock_a._active is False
        assert lock_a.session_id is None
        assert lock_a._heartbeat_task is None

    @pytest.mark.asyncio
    async def test_can_take_over_after_soft_release(self, lock_a, lock_b):
        """Soft failover: leader shuts down cleanly by calling release_lock."""
        await lock_a.acquire_lock()
        await lock_a.release_lock()

        assert await lock_b.can_take_over_lock() is True
        assert await lock_b.acquire_lock() is True


class TestConsulLockIntegrationHardFailover:
    @pytest.mark.asyncio
    async def test_hard_failover_lock_released_after_ttl(self, consul_server):
        """
        Hard failover: the leader stops renewing its session (simulates network failure).
        After the TTL expires Consul releases the lock and a standby can take over.
        """
        original_ttl = ConsulLock.SESSION_TTL
        ConsulLock.SESSION_TTL = 10  # seconds – minimum Consul accepts
        key = _unique_key()
        leader = make_lock(consul_server, lock_key=key)
        standby = make_lock(consul_server, lock_key=key)

        try:
            acquired = await leader.acquire_lock()
            assert acquired is True

            # Simulate network failure: cancel the heartbeat task and close the HTTP
            # session so no renewal traffic reaches Consul.
            if leader._heartbeat_task:
                leader._heartbeat_task.cancel()
                try:
                    await leader._heartbeat_task
                except asyncio.CancelledError:
                    pass
            leader._heartbeat_task = None
            await leader.http_session.close()

            # Wait until Consul expires the session and the lock can be re-acquired.
            # Expiration timing can vary a bit under load, so poll with a hard timeout.
            deadline = asyncio.get_running_loop().time() + (ConsulLock.SESSION_TTL * 3)
            acquired_by_standby = False

            while asyncio.get_running_loop().time() < deadline:
                if await standby.can_take_over_lock() and await standby.acquire_lock():
                    acquired_by_standby = True
                    break
                await asyncio.sleep(1)

            assert acquired_by_standby is True
        finally:
            ConsulLock.SESSION_TTL = original_ttl
            await standby.release_lock()
            await standby.http_session.close()
            # leader session is already closed above; nothing to clean up

    @pytest.mark.asyncio
    async def test_heartbeat_failure_marks_lock_inactive(self, consul_server):
        """
        When the heartbeat repeatedly fails (e.g. Consul unreachable), the lock
        should set _active=False after MAX_HEARTBEAT_FAILURES attempts.
        """
        lock = make_lock(consul_server, lock_key=_unique_key())
        original_session = lock.http_session

        try:
            acquired = await lock.acquire_lock()
            assert acquired is True

            # Stop the real heartbeat task.
            if lock._heartbeat_task:
                lock._heartbeat_task.cancel()
                try:
                    await lock._heartbeat_task
                except asyncio.CancelledError:
                    pass
            lock._heartbeat_task = None

            # Simulate repeated renewal failures by pointing to a bad endpoint.
            bad_session = aiohttp.ClientSession("http://127.0.0.1:1")
            try:
                lock.http_session = bad_session
                lock._active = True  # re-arm the flag so heartbeat will run

                # Drive the heartbeat coroutine directly with a no-op sleep.
                with mock.patch("app.lock.consul_lock.asyncio.sleep", new_callable=mock.AsyncMock):
                    await lock._heartbeat()

                assert lock._active is False
                assert lock._heartbeat_failures == ConsulLock.MAX_HEARTBEAT_FAILURES
            finally:
                await bad_session.close()
        finally:
            lock.http_session = original_session
            await original_session.close()


class TestConsulLockIntegrationWaitForUnlock:
    @pytest.mark.asyncio
    async def test_wait_for_unlock_returns_after_release(self, lock_a, lock_b):
        await lock_a.acquire_lock()

        # Start the blocking wait as a background task, then release after a delay
        # long enough for both internal GETs to have started (first returns quickly,
        # second blocks until the key changes).
        wait_task = asyncio.create_task(lock_b.wait_for_unlock())
        await asyncio.sleep(1)
        await lock_a.release_lock()
        await wait_task

        assert await lock_b.acquire_lock() is True
