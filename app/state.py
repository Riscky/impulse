"""
State interface.

The classes in this file abstract away reading from/writing to the state directory, so that we can
swap out on-disk storage for e.g. S3 storage.
"""

import pathlib
import shutil
from abc import ABC, abstractmethod
from typing import Iterator, Literal, cast
import io


# FIXME: Text/Bytes IO types are annoying, find better type.
# Python 3.14 has BytesIO/TextIO, but we have to support 3.12.
BytesReader = io.BufferedReader
BytesWriter = io.BufferedWriter
TextReader = io.TextIOWrapper
TextWriter = io.TextIOWrapper

StateKey = pathlib.Path | str


class State(ABC):
    """
    Abstract base class for
    """

    @abstractmethod
    def __init__(self, base_path: str) -> None:
        pass

    @abstractmethod
    def list_keys(self, prefix: StateKey) -> Iterator[pathlib.Path]:
        pass

    @abstractmethod
    def exists(self, path: StateKey) -> bool:
        pass

    @abstractmethod
    def delete(self, path: StateKey) -> None:
        pass

    @abstractmethod
    def delete_recursive(self, prefix: StateKey) -> None:
        pass

    @abstractmethod
    def write_text(self, path: StateKey) -> TextWriter:
        pass

    @abstractmethod
    def write_bytes(self, path: StateKey) -> BytesWriter:
        pass

    @abstractmethod
    def read_text(self, path: StateKey) -> TextReader:
        pass

    @abstractmethod
    def read_bytes(self, path: StateKey) -> BytesReader:
        pass

    @abstractmethod
    def ensure_dir(self, path: StateKey) -> None:
        pass


class FileState(State):
    def __init__(self, base_path: StateKey) -> None:
        self.base_path = pathlib.Path(base_path)

    def list_keys(self, prefix: StateKey) -> Iterator[pathlib.Path]:
        for path, _, files in (self.base_path / prefix).walk():
            for filename in files:
                yield (path / filename).relative_to(self.base_path)

    def exists(self, path: StateKey) -> bool:
        return (self.base_path / path).exists()

    def delete(self, path: StateKey) -> None:
        pathlib.Path(path).unlink()

    def delete_recursive(self, prefix: StateKey) -> None:
        path = (self.base_path / prefix).resolve()
        assert path != self.base_path.resolve()
        shutil.rmtree(path)

    def write_text(self, path: StateKey) -> TextWriter:
        return cast(TextWriter, self._writer(path, "w"))

    def read_text(self, path: StateKey) -> TextReader:
        return cast(TextReader, self._reader(path, "r"))

    def write_bytes(self, path: StateKey) -> BytesWriter:
        return cast(BytesWriter, self._writer(path, "wb"))

    def read_bytes(self, path: StateKey) -> BytesReader:
        return cast(BytesReader, self._reader(path, "rb"))

    def ensure_dir(self, path: StateKey) -> None:
        (self.base_path / path).mkdir(exist_ok=True)

    def _reader(self, path: StateKey, mode: Literal["r", "rb"]) -> TextReader | BytesReader:
        source_path = self.base_path / path

        return open(source_path, mode)  # type:ignore

    def _writer(self, path: StateKey, mode: Literal["w", "wb"]) -> TextWriter | BytesWriter:
        destination_path = self.base_path / path

        destination_path.parent.mkdir(parents=True, exist_ok=True)
        return open(destination_path, mode)  # type:ignore
