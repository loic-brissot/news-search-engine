import socket
import tomllib
from pathlib import Path

import pytest
from pytest_socket import SocketBlockedError

import nse


def test_version_matches_pyproject() -> None:
    pyproject_path = Path(__file__).resolve().parents[2] / "pyproject.toml"
    with pyproject_path.open("rb") as f:
        pyproject = tomllib.load(f)

    assert nse.__version__ == pyproject["project"]["version"]


def test_network_socket_is_disabled() -> None:
    with (
        pytest.raises(SocketBlockedError),
        socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock,
    ):
        sock.connect(("127.0.0.1", 80))
