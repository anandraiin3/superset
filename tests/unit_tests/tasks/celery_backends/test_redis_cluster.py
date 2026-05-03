# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Tests for the Redis Cluster Celery result backend.

These tests do not connect to a real Redis Cluster; they exercise URL
parsing, parameter normalisation, and client construction by patching
``redis.cluster.RedisCluster``.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from celery import Celery
from celery.app import backends as celery_backends
from celery.exceptions import ImproperlyConfigured

from superset.tasks.celery_backends import (
    register_superset_backends,
    SUPERSET_BACKEND_ALIASES,
)
from superset.tasks.celery_backends.redis_cluster import RedisClusterBackend


@pytest.fixture
def celery_app() -> Celery:
    return Celery("test")


@pytest.fixture
def fake_cluster() -> Any:
    """Patch ``redis.cluster.RedisCluster`` and return the mock class."""

    with patch(
        "superset.tasks.celery_backends.redis_cluster.RedisCluster"
    ) as cluster_cls:
        cluster_cls.return_value = MagicMock(name="RedisClusterClient")
        yield cluster_cls


def _build_backend(
    celery_app: Celery, url: str, fake_cluster: Any
) -> RedisClusterBackend:
    return RedisClusterBackend(app=celery_app, url=url)


def test_backend_aliases_registered() -> None:
    """The package import registers ``rediscluster``/``redisclusters`` schemes."""

    register_superset_backends()
    for scheme in SUPERSET_BACKEND_ALIASES:
        assert (
            celery_backends.BACKEND_ALIASES[scheme]
            == (SUPERSET_BACKEND_ALIASES[scheme])
        )


def test_register_superset_backends_does_not_clobber_existing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``register_superset_backends`` is idempotent and non-destructive."""

    fake_aliases = {"rediscluster": "third_party:Backend"}
    monkeypatch.setattr(celery_backends, "BACKEND_ALIASES", fake_aliases)
    register_superset_backends()
    assert fake_aliases["rediscluster"] == "third_party:Backend"
    # ``redisclusters`` was not present, so the Superset alias is added
    assert fake_aliases["redisclusters"] == (SUPERSET_BACKEND_ALIASES["redisclusters"])


def test_single_node_url_parses_to_one_startup_node(
    celery_app: Celery, fake_cluster: Any
) -> None:
    backend = _build_backend(celery_app, "rediscluster://node-a:7000/0", fake_cluster)

    assert backend.connparams["startup_nodes"] == [
        {"host": "node-a", "port": 7000},
    ]
    # ``db`` is preserved on connparams for parity, but stripped on client init
    assert backend.connparams["host"] == "node-a"
    assert backend.connparams["port"] == 7000


def test_multi_node_url_parses_each_chunk(
    celery_app: Celery, fake_cluster: Any
) -> None:
    url = (
        "rediscluster://node-a:7000;"
        "rediscluster://node-b:7001;"
        "rediscluster://node-c:7002/0"
    )
    backend = _build_backend(celery_app, url, fake_cluster)

    assert backend.connparams["startup_nodes"] == [
        {"host": "node-a", "port": 7000},
        {"host": "node-b", "port": 7001},
        {"host": "node-c", "port": 7002},
    ]


def test_password_and_username_propagate(celery_app: Celery, fake_cluster: Any) -> None:
    backend = _build_backend(
        celery_app,
        "rediscluster://user:secret@node-a:7000/0",
        fake_cluster,
    )

    _ = backend.client  # trigger client construction
    kwargs = fake_cluster.call_args.kwargs

    assert kwargs["password"] == "secret"  # noqa: S105
    # username is forwarded by Celery's parser when present
    assert kwargs.get("username") == "user"


def test_tls_scheme_enables_ssl(celery_app: Celery, fake_cluster: Any) -> None:
    backend = _build_backend(celery_app, "redisclusters://node-a:7000/0", fake_cluster)

    _ = backend.client
    kwargs = fake_cluster.call_args.kwargs

    assert kwargs["ssl"] is True


def test_db_is_stripped_before_client_construction(
    celery_app: Celery, fake_cluster: Any
) -> None:
    """Redis Cluster only supports DB 0; ``db`` must not reach the client."""

    backend = _build_backend(celery_app, "rediscluster://node-a:7000/3", fake_cluster)

    _ = backend.client
    kwargs = fake_cluster.call_args.kwargs
    assert "db" not in kwargs
    assert "connection_class" not in kwargs


def test_startup_nodes_contains_clusternodes(
    celery_app: Celery, fake_cluster: Any
) -> None:
    from redis.cluster import ClusterNode

    backend = _build_backend(
        celery_app,
        "rediscluster://node-a:7000;rediscluster://node-b:7001/0",
        fake_cluster,
    )

    _ = backend.client
    nodes = fake_cluster.call_args.kwargs["startup_nodes"]
    assert all(isinstance(node, ClusterNode) for node in nodes)
    assert [(n.host, n.port) for n in nodes] == [
        ("node-a", 7000),
        ("node-b", 7001),
    ]


def test_missing_redis_cluster_dependency_raises(
    celery_app: Celery, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When ``redis.cluster`` is unavailable the backend refuses to start."""

    monkeypatch.setattr(
        "superset.tasks.celery_backends.redis_cluster.RedisCluster",
        None,
    )

    with pytest.raises(ImproperlyConfigured):
        RedisClusterBackend(app=celery_app, url="rediscluster://node:7000/0")


def test_empty_url_raises(celery_app: Celery, fake_cluster: Any) -> None:
    backend = RedisClusterBackend.__new__(RedisClusterBackend)
    with pytest.raises(ImproperlyConfigured):
        backend._params_from_url(";", {})


def test_non_tls_drops_ssl_kwargs(celery_app: Celery, fake_cluster: Any) -> None:
    """``ssl_*`` kwargs leaking from defaults must not reach the cluster."""

    backend = _build_backend(celery_app, "rediscluster://node-a:7000/0", fake_cluster)
    # Inject SSL kwargs as if a third party seeded them via app config.
    backend.connparams.update(
        {
            "ssl_certfile": "cert.pem",  # noqa: S108
            "ssl_cert_reqs": "required",
        }
    )

    _ = backend.client
    kwargs = fake_cluster.call_args.kwargs

    # ssl is not set, so SSL kwargs must be stripped before constructing the
    # cluster client — otherwise RedisCluster attempts a TLS handshake.
    assert "ssl_certfile" not in kwargs
    assert "ssl_cert_reqs" not in kwargs


def test_startup_nodes_only_used_when_url_lacks_them(
    celery_app: Celery, fake_cluster: Any
) -> None:
    """When ``startup_nodes`` is empty the backend falls back to host/port."""

    backend = _build_backend(celery_app, "rediscluster://node-a:7000/0", fake_cluster)
    # Force the fallback path: drop startup_nodes that the URL parser populated.
    backend.connparams.pop("startup_nodes", None)

    _ = backend.client
    nodes = fake_cluster.call_args.kwargs["startup_nodes"]
    assert [(n.host, n.port) for n in nodes] == [("node-a", 7000)]
