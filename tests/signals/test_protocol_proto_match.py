"""Server protos stay byte-identical to signals-protocol when that checkout is here."""

from __future__ import annotations

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
LOCAL = ROOT / "semantica" / "signals" / "proto" / "zndx" / "semantica" / "v1"
PROTOCOL = (
    Path.home()
    / "local/src/wxs/signals-engine/components/signals-protocol/proto/zndx/semantica/v1"
)


def test_server_proto_matches_signals_protocol():
    if not PROTOCOL.is_dir():
        pytest.skip("signals-protocol checkout is not on this machine")
    local_files = sorted(path.name for path in LOCAL.glob("*.proto"))
    protocol_files = sorted(path.name for path in PROTOCOL.glob("*.proto"))
    assert local_files == protocol_files
    for name in local_files:
        assert (LOCAL / name).read_bytes() == (PROTOCOL / name).read_bytes()
