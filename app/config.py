"""Runtime configuration, all overridable through environment variables."""

from __future__ import annotations

import os
from pathlib import Path


def _apply_git_server_defaults() -> None:
    """Make `git upload-pack` spawned for `file://` clones advertise filters.

    Debian/Ubuntu's git ships with ``uploadpack.allowFilter`` disabled by
    default, which makes ``git clone --filter=blob:none file://...`` silently
    ignore the filter and fetch every blob.  The same variables are inherited
    by every git child process, including the upload-pack side of a local
    ``file://`` transport.  ``setdefault`` keeps an explicit operator override
    intact.
    """
    defaults = {
        "GIT_CONFIG_COUNT": "3",
        "GIT_CONFIG_KEY_0": "uploadpack.allowFilter",
        "GIT_CONFIG_VALUE_0": "true",
        "GIT_CONFIG_KEY_1": "uploadpack.allowReachableSHA1InWant",
        "GIT_CONFIG_VALUE_1": "true",
        "GIT_CONFIG_KEY_2": "uploadpack.allowAnySHA1InWant",
        "GIT_CONFIG_VALUE_2": "true",
        "GIT_TERMINAL_PROMPT": "0",
    }
    for key, value in defaults.items():
        os.environ.setdefault(key, value)


_apply_git_server_defaults()


def _int_env(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


class Settings:
    """Resolved service settings."""

    def __init__(self) -> None:
        self.host: str = os.environ.get("APP_HOST", "0.0.0.0")
        self.port: int = _int_env("APP_PORT", 8080)

        self.data_dir: Path = Path(os.environ.get("DATA_DIR", "/data")).expanduser().resolve()
        self.source_repo: Path = Path(
            os.environ.get("SOURCE_REPO", str(self.data_dir / "source-repo"))
        ).expanduser().resolve()
        # A file:// URL to the bundled local monorepo by default; can point at
        # any reachable git origin (http/ssh/path) for real deployments.
        self.source_url: str = os.environ.get("SOURCE_URL") or f"file://{self.source_repo}"

        self.state_dir: Path = self.data_dir / "state"
        self.cache_dir: Path = self.data_dir / "cache"
        self.cache_repo: Path = self.cache_dir / "monorepo-cache.git"
        self.artifact_root: Path = self.data_dir / "artifacts"
        self.tmp_dir: Path = self.data_dir / "tmp"

        self.worker_concurrency: int = _int_env("WORKER_CONCURRENCY", 4)
        self.git_timeout: int = _int_env("GIT_TIMEOUT_SECONDS", 600)
        self.max_delay_seconds: float = float(_int_env("MAX_DELAY_SECONDS", 60))
        self.archive_compress_level: int = _int_env("ARCHIVE_COMPRESS_LEVEL", 6)
        self.sync_cache_on_start: bool = os.environ.get("SYNC_CACHE_ON_START", "1") not in (
            "0",
            "false",
            "False",
        )

    def ensure_dirs(self) -> None:
        for directory in (
            self.data_dir,
            self.state_dir,
            self.cache_dir,
            self.artifact_root,
            self.tmp_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)


settings = Settings()
