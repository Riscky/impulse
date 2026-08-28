import re
from datetime import datetime, timezone
from pathlib import Path

import yaml
from pydantic import ValidationError

from app.logging import logger
from app.config.environment import get_environment_config
from app.ui.authentication.models.auth_session import AuthSession

_SESSION_ID_PATTERN = re.compile(r"^[a-f0-9]{64}$")


class FileSessionStore:
    def __init__(self, root_dir: str):
        self.root_dir = Path(root_dir)

    def save_session(self, session: AuthSession) -> None:
        path = self._session_path(session.session_id)
        if not path:
            raise ValueError("invalid session id")

        payload = {
            "session_id": session.session_id,
            "user_id": session.user_id,
            "created_at": session.created_at.isoformat(),
            "expires_at": session.expires_at.isoformat(),
        }

        with get_environment_config().state.write_text(path) as f:
            yaml.safe_dump(payload, f, sort_keys=False)

    def load_session(self, session_id: str) -> AuthSession | None:
        path = self._session_path(session_id)
        if path is None:
            return None
        state = get_environment_config().state

        try:
            with state.read_text(path) as f:
                raw = f.read()

            data = yaml.safe_load(raw) if raw.strip() else {}
            if not isinstance(data, dict):
                return None
            session = AuthSession.model_validate(data)
        except FileNotFoundError:
            return None
        except (OSError, yaml.YAMLError, ValidationError) as exc:
            logger.warning("Failed to parse auth session file", extra={"path": str(path), "error": str(exc)})
            return None

        if session.session_id != session_id:
            return None

        if self._is_expired(session.expires_at):
            self.delete_session(session_id)
            return None
        return session

    def delete_session(self, session_id: str) -> None:
        path = self._session_path(session_id)
        state = get_environment_config().state
        if path and state.exists(path):
            state.delete(path)

    def cleanup_expired(self) -> int:
        state = get_environment_config().state
        if not state.exists(self.root_dir):
            return 0

        removed = 0
        now = datetime.now(timezone.utc)
        for path in state.list_keys(self.root_dir):
            if path.suffix != ".yaml":
                continue

            try:
                with state.read_text(path) as f:
                    raw = f.read()

                data = yaml.safe_load(raw) if raw.strip() else {}
                if not isinstance(data, dict):
                    continue
                session = AuthSession.model_validate(data)

            except (OSError, yaml.YAMLError, ValidationError):
                logger.warning("Failed to load session file", extra={"path": str(path)})
                continue

            if self._is_expired(session.expires_at, now):
                state.delete(path)
                removed += 1
        return removed

    def _session_path(self, session_id: str) -> Path | None:
        if not _SESSION_ID_PATTERN.fullmatch(session_id):
            return None
        return self.root_dir / f"{session_id}.yaml"

    @staticmethod
    def _is_expired(expires_at: datetime, now: datetime | None = None) -> bool:
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        now = now or datetime.now(timezone.utc)
        return expires_at <= now
