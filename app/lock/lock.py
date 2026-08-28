import asyncio
import os
import shutil
import socket
import time
from pathlib import Path
import abc

from app.config.environment import get_environment_config
from app.logging import logger


class Lock(abc.ABC):
    """
    Abstract base class for lock implementations. Provides a common interface for acquiring,
    releasing, and checking the status of a lock.
    """

    @abc.abstractmethod
    async def acquire_lock(self) -> bool: ...

    @abc.abstractmethod
    async def can_take_over_lock(self) -> bool: ...

    @abc.abstractmethod
    async def get_lock_info(self) -> tuple[str | None, str | None]: ...

    @abc.abstractmethod
    async def is_locked(self) -> bool: ...

    @abc.abstractmethod
    async def release_lock(self): ...

    @abc.abstractmethod
    async def wait_for_unlock(self): ...
