"""Unit tests for app.lock.consul_lock module."""

import asyncio
import base64
import json
from unittest.mock import AsyncMock, Mock, patch

import pytest

from app.lock.consul_lock import ConsulLock


@pytest.fixture
def mock_http_session():
    """Create a mocked aiohttp client session used by ConsulLock."""
    return Mock(put=AsyncMock(), get=AsyncMock())


@pytest.fixture
def consul_lock(mock_http_session):
    """Create a ConsulLock with deterministic host/pid and mocked HTTP session."""
    with patch("app.lock.consul_lock.socket.gethostname", return_value="test-host"), patch(
        "app.lock.consul_lock.os.getpid", return_value=12345
    ), patch("app.lock.consul_lock.aiohttp.ClientSession", return_value=mock_http_session):
        lock = ConsulLock(
            lock_key="/leader/lock",
            host="consul.service",
            port=8500,
            scheme="http",
            token="secret-token",
            dc="dc1",
        )

    return lock


class TestConsulLockInit:
    def test_init_configures_client_and_state(self):
        with patch("app.lock.consul_lock.socket.gethostname", return_value="host-a"), patch(
            "app.lock.consul_lock.os.getpid", return_value=42
        ), patch("app.lock.consul_lock.aiohttp.ClientSession") as mock_client_session:
            lock = ConsulLock(
                lock_key="/service/primary",
                host="consul.local",
                port=8500,
                scheme="https",
                token="token-1",
                dc="dc-west",
            )

            assert lock.lock_key == "service/primary"
            assert lock.session_id is None
            assert lock._active is False
            assert lock._heartbeat_task is None
            assert lock._heartbeat_failures == 0
            assert lock._hostname == "host-a"
            assert lock._pid == 42
            assert lock._dc == "dc-west"

            mock_client_session.assert_called_once_with(
                "https://consul.local:8500", headers={"X-Consul-Token": "token-1"}
            )


class TestConsulLockAcquireLock:
    @pytest.mark.asyncio
    async def test_acquire_lock_returns_true_when_already_active(self, consul_lock):
        consul_lock._active = True
        consul_lock.session_id = "session-1"

        with patch.object(consul_lock, "_create_session", new_callable=AsyncMock) as mock_create_session, patch.object(
            consul_lock, "_acquire_lock", new_callable=AsyncMock
        ) as mock_acquire:
            result = await consul_lock.acquire_lock()

        assert result is True
        mock_create_session.assert_not_called()
        mock_acquire.assert_not_called()

    @pytest.mark.asyncio
    async def test_acquire_lock_returns_false_when_session_creation_fails(self, consul_lock):
        with patch.object(consul_lock, "_create_session", new_callable=AsyncMock, return_value=None), patch.object(
            consul_lock, "_acquire_lock", new_callable=AsyncMock
        ) as mock_acquire:
            result = await consul_lock.acquire_lock()

        assert result is False
        assert consul_lock.session_id is None
        mock_acquire.assert_not_called()

    @pytest.mark.asyncio
    async def test_acquire_lock_returns_false_when_lock_acquire_fails(self, consul_lock):
        with patch.object(consul_lock, "_create_session", new_callable=AsyncMock, return_value="session-2"), patch.object(
            consul_lock, "_acquire_lock", new_callable=AsyncMock, return_value=False
        ):
            result = await consul_lock.acquire_lock()

        assert result is False
        assert consul_lock.session_id == "session-2"
        assert consul_lock._heartbeat_task is None

    @pytest.mark.asyncio
    async def test_acquire_lock_starts_heartbeat_task_on_success(self, consul_lock):
        mock_loop = Mock()
        mock_task = Mock()
        mock_loop.create_task.return_value = mock_task

        with patch.object(consul_lock, "_create_session", new_callable=AsyncMock, return_value="session-3"), patch.object(
            consul_lock, "_acquire_lock", new_callable=AsyncMock, return_value=True
        ), patch("app.lock.consul_lock.asyncio.get_running_loop", return_value=mock_loop):
            result = await consul_lock.acquire_lock()

        assert result is True
        assert consul_lock.session_id == "session-3"
        assert consul_lock._heartbeat_task == mock_task
        mock_loop.create_task.assert_called_once()


class TestConsulLockSessionApis:
    @pytest.mark.asyncio
    async def test_create_session_returns_id(self, consul_lock, mock_http_session):
        mock_response = Mock()
        mock_response.json = AsyncMock(return_value={"ID": "session-abc"})
        mock_http_session.put.return_value = mock_response

        session_id = await consul_lock._create_session()

        assert session_id == "session-abc"
        mock_http_session.put.assert_awaited_once_with(
            "/v1/session/create",
            json={
                "Name": "IMPulse primary (test-host:12345)",
                "TTL": "30s",
                "Behavior": "release",
                "LockDelay": "0s",
            },
            params={"dc": "dc1"},
        )

    @pytest.mark.asyncio
    async def test_create_session_returns_none_without_id(self, consul_lock, mock_http_session):
        mock_response = Mock()
        mock_response.json = AsyncMock(return_value={})
        mock_http_session.put.return_value = mock_response

        with patch("app.lock.consul_lock.logger") as mock_logger:
            session_id = await consul_lock._create_session()

        assert session_id is None
        mock_logger.error.assert_called_once_with("Could not create Consul session")

    @pytest.mark.asyncio
    async def test_create_session_handles_exception(self, consul_lock, mock_http_session):
        mock_http_session.put.side_effect = RuntimeError("consul unavailable")

        with patch("app.lock.consul_lock.logger") as mock_logger:
            session_id = await consul_lock._create_session()

        assert session_id is None
        mock_logger.error.assert_called_once()

    @pytest.mark.asyncio
    async def test_acquire_lock_api_returns_true_for_true_response(self, consul_lock, mock_http_session):
        mock_response = Mock()
        mock_response.text = AsyncMock(return_value="true")
        mock_http_session.put.return_value = mock_response

        result = await consul_lock._acquire_lock("session-1")

        assert result is True
        mock_http_session.put.assert_awaited_once_with(
            "/v1/kv/leader/lock",
            json={"Node": "test-host", "PID": "12345"},
            params={"acquire": "session-1", "dc": "dc1"},
        )

    @pytest.mark.asyncio
    async def test_acquire_lock_api_returns_false_for_non_true_response(self, consul_lock, mock_http_session):
        mock_response = Mock()
        mock_response.text = AsyncMock(return_value="false")
        mock_http_session.put.return_value = mock_response

        with patch("app.lock.consul_lock.logger") as mock_logger:
            result = await consul_lock._acquire_lock("session-2")

        assert result is False
        mock_logger.error.assert_called_once_with("Could not acquire Consul lock")


class TestConsulLockStateMethods:
    @pytest.mark.asyncio
    async def test_can_take_over_lock_inverts_is_locked(self, consul_lock):
        with patch.object(consul_lock, "is_locked", new_callable=AsyncMock, return_value=False):
            assert await consul_lock.can_take_over_lock() is True

        with patch.object(consul_lock, "is_locked", new_callable=AsyncMock, return_value=True):
            assert await consul_lock.can_take_over_lock() is False

    @pytest.mark.asyncio
    async def test_get_lock_info_reads_node_and_pid(self, consul_lock):
        value_b64 = base64.b64encode(json.dumps({"Node": "host-b", "PID": "999"}).encode()).decode()
        with patch.object(
            consul_lock,
            "_get_lock_record",
            new_callable=AsyncMock,
            return_value={"Value": value_b64},
        ):
            hostname, pid = await consul_lock.get_lock_info()

        assert hostname == "host-b"
        assert pid == "999"

    @pytest.mark.asyncio
    async def test_get_lock_info_returns_none_tuple_for_invalid_record(self, consul_lock):
        with patch.object(consul_lock, "_get_lock_record", new_callable=AsyncMock, return_value={"Value": {}}):
            hostname, pid = await consul_lock.get_lock_info()

        assert hostname is None
        assert pid is None

    @pytest.mark.asyncio
    async def test_is_locked_reflects_record_presence(self, consul_lock):
        with patch.object(consul_lock, "_get_lock_record", new_callable=AsyncMock, return_value={"Session": "s1"}):
            assert await consul_lock.is_locked() is True

        with patch.object(consul_lock, "_get_lock_record", new_callable=AsyncMock, return_value=None):
            assert await consul_lock.is_locked() is False

        with patch.object(consul_lock, "_get_lock_record", new_callable=AsyncMock, return_value={"Session": None}):
            assert await consul_lock.is_locked() is False

        with patch.object(consul_lock, "_get_lock_record", new_callable=AsyncMock, return_value={}):
            assert await consul_lock.is_locked() is False


class TestConsulLockReleaseAndWait:
    @pytest.mark.asyncio
    async def test_release_lock_cancels_heartbeat_and_releases_session(self, consul_lock, mock_http_session):
        task = asyncio.create_task(asyncio.sleep(1000))
        consul_lock._heartbeat_task = task
        consul_lock._active = True
        consul_lock.session_id = "session-release"

        await consul_lock.release_lock()

        assert consul_lock._active is False
        assert consul_lock._heartbeat_task is None
        assert consul_lock.session_id is None
        assert task.cancelled() is True
        mock_http_session.put.assert_awaited_once_with(
            "/v1/kv/leader/lock",
            json={"Node": "test-host", "PID": "12345"},
            params={"release": "session-release", "dc": "dc1"},
        )

    @pytest.mark.asyncio
    async def test_release_lock_no_session_skips_release_call(self, consul_lock, mock_http_session):
        consul_lock.session_id = None

        await consul_lock.release_lock()

        mock_http_session.put.assert_not_called()

    @pytest.mark.asyncio
    async def test_wait_for_unlock_uses_modify_index_for_second_request(self, consul_lock, mock_http_session):
        first_response = Mock()
        first_response.json = AsyncMock(return_value=[{"ModifyIndex": 123}])
        second_response = Mock()

        mock_http_session.get.side_effect = [first_response, second_response]

        await consul_lock.wait_for_unlock()

        assert mock_http_session.get.await_count == 2
        assert mock_http_session.get.await_args_list[0].args[0] == "/v1/kv/leader/lock?index=1"
        assert mock_http_session.get.await_args_list[0].kwargs == {"params": {"dc": "dc1"}}
        assert mock_http_session.get.await_args_list[1].args[0] == "/v1/kv/leader/lock?index=123"
        assert mock_http_session.get.await_args_list[1].kwargs == {"params": {"dc": "dc1"}}


class TestConsulLockHeartbeatAndRecord:
    @pytest.mark.asyncio
    async def test_heartbeat_renews_and_sleeps(self, consul_lock, mock_http_session):
        consul_lock._active = True
        consul_lock.session_id = "session-heartbeat"

        async def stop_after_first_sleep(_delay):
            consul_lock._active = False

        with patch("app.lock.consul_lock.asyncio.sleep", side_effect=stop_after_first_sleep) as mock_sleep:
            await consul_lock._heartbeat()

        mock_http_session.put.assert_awaited_once_with(
            "/v1/session/renew/session-heartbeat", params={"dc": "dc1"}
        )
        mock_sleep.assert_awaited_once_with(ConsulLock.HEARTBEAT_SEC)
        assert consul_lock._heartbeat_failures == 0

    @pytest.mark.asyncio
    async def test_heartbeat_stops_after_max_failures(self, consul_lock, mock_http_session):
        consul_lock._active = True
        consul_lock.session_id = "session-heartbeat"
        mock_http_session.put.side_effect = Exception("renew failed")

        with patch("app.lock.consul_lock.asyncio.sleep", new_callable=AsyncMock), patch(
            "app.lock.consul_lock.logger"
        ) as mock_logger:
            await consul_lock._heartbeat()

        assert consul_lock._active is False
        assert consul_lock._heartbeat_failures == ConsulLock.MAX_HEARTBEAT_FAILURES
        mock_logger.error.assert_called_once_with("Stepping down as primary server due to heartbeat failures")

    @pytest.mark.asyncio
    async def test_get_lock_record_returns_first_item(self, consul_lock, mock_http_session):
        mock_response = Mock()
        mock_response.json = AsyncMock(return_value=[{"Session": "session-1"}, {"Session": "session-2"}])
        mock_http_session.get.return_value = mock_response

        record = await consul_lock._get_lock_record()

        assert record == {"Session": "session-1"}
        mock_http_session.get.assert_awaited_once_with("/v1/kv/leader/lock", params={"dc": "dc1"})

    @pytest.mark.asyncio
    async def test_get_lock_record_returns_none_on_exception(self, consul_lock, mock_http_session):
        mock_http_session.get.side_effect = Exception("network error")

        with patch("app.lock.consul_lock.logger") as mock_logger:
            record = await consul_lock._get_lock_record()

        assert record is None
        mock_logger.warning.assert_called_once()
