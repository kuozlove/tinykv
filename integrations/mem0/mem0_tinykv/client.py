"""TinyKV RawKV client used by the Mem0 history backend."""

from __future__ import annotations

import os
from typing import Iterator, Optional
from urllib.parse import urlparse

import grpc

from .proto import rawkv_pb2 as pb
from .proto import rawkv_pb2_grpc as pb_grpc

DEFAULT_TARGET = "127.0.0.1:20160"
DEFAULT_CF = "default"


class TinyKVError(RuntimeError):
    pass


class TinyKVClient:
    def __init__(
        self,
        target: Optional[str] = None,
        *,
        namespace: str = "mem0",
        timeout: float = 10.0,
        region_id: Optional[int] = None,
        peer_id: Optional[int] = None,
        store_id: Optional[int] = None,
        region_version: int = 1,
        region_conf_version: int = 1,
    ):
        self.target = target or os.getenv("TINYKV_ADDR", DEFAULT_TARGET)
        self.namespace = namespace
        self.timeout = timeout
        self.cf = os.getenv("TINYKV_CF", DEFAULT_CF)
        self.region_id = int(region_id or os.getenv("TINYKV_REGION_ID", "2"))
        self.peer_id = int(peer_id or os.getenv("TINYKV_PEER_ID", "3"))
        self.store_id = int(store_id or os.getenv("TINYKV_STORE_ID", "1"))
        self.region_version = int(os.getenv("TINYKV_REGION_VERSION", str(region_version)))
        self.region_conf_version = int(os.getenv("TINYKV_REGION_CONF_VERSION", str(region_conf_version)))
        self.channel = grpc.insecure_channel(self.target)
        self.stub = pb_grpc.TinyKvStub(self.channel)
        self.context = pb.Context(
            region_id=self.region_id,
            region_epoch=pb.RegionEpoch(version=self.region_version, conf_ver=self.region_conf_version),
            peer=pb.Peer(id=self.peer_id, store_id=self.store_id),
        )

    @classmethod
    def from_dsn(cls, dsn: str) -> "TinyKVClient":
        """Create a client from tinykv://host:port/namespace?region_id=..."""
        if not dsn.startswith("tinykv://"):
            return cls()
        parsed = urlparse(dsn)
        target = parsed.netloc or DEFAULT_TARGET
        namespace = parsed.path.lstrip("/") or os.getenv("MEM0_TINYKV_NAMESPACE", "mem0")
        query = {}
        if parsed.query:
            from urllib.parse import parse_qs

            query = parse_qs(parsed.query)

        def one(name: str, default: Optional[int] = None) -> Optional[int]:
            values = query.get(name)
            return int(values[0]) if values else default

        return cls(
            target,
            namespace=namespace,
            region_id=one("region_id"),
            peer_id=one("peer_id"),
            store_id=one("store_id"),
        )

    def _check(self, response) -> None:
        if response.HasField("region_error"):
            raise TinyKVError(f"TinyKV region error for {self.target}: {response.region_error}")
        if response.error:
            raise TinyKVError(response.error)

    def get(self, key: bytes) -> Optional[bytes]:
        response = self.stub.RawGet(
            pb.RawGetRequest(context=self.context, key=key, cf=self.cf),
            timeout=self.timeout,
        )
        self._check(response)
        return None if response.not_found else response.value

    def put(self, key: bytes, value: bytes) -> None:
        response = self.stub.RawPut(
            pb.RawPutRequest(context=self.context, key=key, value=value, cf=self.cf),
            timeout=self.timeout,
        )
        self._check(response)

    def delete(self, key: bytes) -> None:
        response = self.stub.RawDelete(
            pb.RawDeleteRequest(context=self.context, key=key, cf=self.cf),
            timeout=self.timeout,
        )
        self._check(response)

    def scan(self, start_key: bytes, *, limit: int = 500) -> list[pb.KvPair]:
        response = self.stub.RawScan(
            pb.RawScanRequest(context=self.context, start_key=start_key, limit=limit, cf=self.cf),
            timeout=self.timeout,
        )
        self._check(response)
        return list(response.kvs)

    def scan_prefix(self, prefix: bytes, *, page_size: int = 500) -> Iterator[tuple[bytes, bytes]]:
        start = prefix
        while True:
            pairs = self.scan(start, limit=page_size)
            if not pairs:
                return
            for pair in pairs:
                if not pair.key.startswith(prefix):
                    return
                yield pair.key, pair.value
            if len(pairs) < page_size:
                return
            start = pairs[-1].key + b"\x00"

    def close(self) -> None:
        self.channel.close()
