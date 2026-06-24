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
"""Celery result backend for Redis Cluster.

The default ``celery.backends.redis.RedisBackend`` shipped with Celery talks
to a single Redis node via ``redis.Redis``. When that node is actually a
Redis Cluster endpoint, slot-routed commands such as ``MGET`` or pipelines
that touch multiple keys raise ``MOVED``/``CROSSSLOT`` errors and async
SQL Lab queries / scheduled reports fail with ``Failed to start remote
query on a worker``.

This backend swaps the underlying client for ``redis.cluster.RedisCluster``
so that result-store operations are routed to the correct shard.

Note: Celery's *broker* uses Kombu's Redis transport, which still requires
single-node semantics. Operators running a Redis Cluster as the broker
should either:

* Pin all broker keys to a single shard via a hash-tagged
  ``broker_transport_options = {"global_keyprefix": "{celery}"}``, or
* Use Redis Sentinel / RabbitMQ as the broker.

See the "Async Queries via Celery" admin docs for full guidance.
"""

from __future__ import annotations

from typing import Any

from celery.backends.redis import RedisBackend
from celery.exceptions import ImproperlyConfigured
from kombu.utils.objects import cached_property

try:
    from redis.cluster import ClusterNode, RedisCluster
except ImportError:  # pragma: no cover - redis is a hard dep, but be defensive
    ClusterNode = None  # type: ignore[assignment,misc]
    RedisCluster = None  # type: ignore[assignment,misc]


E_REDIS_CLUSTER_MISSING = """
You need to install ``redis>=4.1`` (which ships ``redis.cluster``) in order \
to use the RedisCluster Celery result store backend.
"""


class RedisClusterBackend(RedisBackend):
    """Celery result backend backed by ``redis.cluster.RedisCluster``.

    Supported URL formats::

        rediscluster://node:6379/0
        rediscluster://user:password@node:6379/0
        rediscluster://node1:6379;rediscluster://node2:6379;rediscluster://node3:6379/0
        redisclusters://node:6379/0   # TLS

    Multiple startup nodes may be supplied by joining individual
    ``rediscluster://...`` URLs with ``;`` (mirroring Celery's
    ``SentinelBackend`` convention). When only a single node is supplied
    the cluster client will discover the remaining nodes via
    ``CLUSTER SLOTS``.
    """

    _SERVER_URI_SEPARATOR = ";"
    _TLS_SCHEME = "redisclusters"

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        if RedisCluster is None:
            raise ImproperlyConfigured(E_REDIS_CLUSTER_MISSING.strip())
        super().__init__(*args, **kwargs)

    def _normalize_chunk(self, chunk: str) -> tuple[str, bool]:
        """Translate a ``rediscluster[s]://`` chunk to a Celery-parseable URL.

        Returns the normalized chunk and whether TLS was requested.

        The translation always emits a plain ``redis://`` scheme so the
        parent ``_params_from_url`` does not attach Celery's
        ``redis.SSLConnection`` (which requires an explicit
        ``ssl_cert_reqs`` and is irrelevant for ``redis.cluster.RedisCluster``,
        which manages its own per-node connections). TLS is signalled to
        the cluster client via the ``ssl=True`` kwarg.
        """

        ssl = False
        if chunk.startswith("redisclusters://"):
            chunk = "redis://" + chunk[len("redisclusters://") :]
            ssl = True
        elif chunk.startswith("rediscluster://"):
            chunk = "redis://" + chunk[len("rediscluster://") :]
        return chunk, ssl

    def _params_from_url(self, url: str, defaults: dict[str, Any]) -> dict[str, Any]:
        chunks = [c for c in url.split(self._SERVER_URI_SEPARATOR) if c]
        if not chunks:
            raise ImproperlyConfigured(
                f"Invalid RedisCluster result_backend URL: {url!r}"
            )

        startup_nodes: list[dict[str, Any]] = []
        ssl_in_url = False
        connparams: dict[str, Any] = {}
        for index, chunk in enumerate(chunks):
            normalized, chunk_ssl = self._normalize_chunk(chunk)
            ssl_in_url = ssl_in_url or chunk_ssl
            data = super()._params_from_url(url=normalized, defaults=defaults)
            startup_nodes.append(
                {
                    "host": data.get("host"),
                    "port": data.get("port"),
                }
            )
            if index == 0:
                # The first chunk seeds shared parameters (db, password,
                # ssl options, etc.). Subsequent chunks contribute hosts only.
                connparams = data

        connparams["startup_nodes"] = startup_nodes
        if ssl_in_url:
            connparams["ssl"] = True
        return connparams

    def _create_client(self, **params: Any) -> Any:
        return self._build_cluster_client(params)

    @cached_property
    def client(self) -> Any:
        return self._build_cluster_client(self.connparams)

    _SSL_KWARGS = ("ssl_certfile", "ssl_keyfile", "ssl_ca_certs", "ssl_cert_reqs")

    def _build_cluster_client(self, params: dict[str, Any]) -> Any:
        params = dict(params)  # copy; never mutate ``connparams`` directly
        startup_nodes_data = params.pop("startup_nodes", None) or []

        # ``connection_class`` and ``db`` are not used by ``RedisCluster``.
        # Redis Cluster only supports logical DB 0; drop the parameter here
        # so the cluster client does not reject the keyword.
        params.pop("connection_class", None)
        params.pop("db", None)
        # ``health_check_interval`` is forwarded as a kwarg to node clients
        # by RedisCluster, so we leave it.

        host = params.pop("host", None)
        port = params.pop("port", None)
        if not startup_nodes_data and host:
            startup_nodes_data = [{"host": host, "port": port or 6379}]

        if not startup_nodes_data:
            raise ImproperlyConfigured(
                "RedisClusterBackend requires at least one startup node "
                "(set via the ``rediscluster://host:port`` URL)."
            )

        # Drop SSL-only kwargs unless TLS is actually enabled — otherwise
        # ``redis.cluster.RedisCluster`` would attempt a TLS handshake.
        if not params.get("ssl"):
            for key in self._SSL_KWARGS:
                params.pop(key, None)

        startup_nodes = [
            ClusterNode(host=node["host"], port=node["port"])
            for node in startup_nodes_data
        ]

        return RedisCluster(startup_nodes=startup_nodes, **params)
