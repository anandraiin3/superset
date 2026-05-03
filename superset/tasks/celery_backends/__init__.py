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
"""Custom Celery result backends bundled with Superset.

Importing this package registers the bundled backends as Celery URL
scheme aliases (e.g. ``rediscluster://``) so they can be referenced
directly from ``CELERY_CONFIG.result_backend``.
"""

from __future__ import annotations

from celery.app import backends as celery_backends

# Backend URL schemes registered by Superset and mapped to the implementation
# class. Importing the package is sufficient to make the schemes resolvable
# via ``celery.app.backends.by_url`` / ``Celery.backend``.
SUPERSET_BACKEND_ALIASES: dict[str, str] = {
    "rediscluster": "superset.tasks.celery_backends.redis_cluster:RedisClusterBackend",  # noqa: E501
    "redisclusters": "superset.tasks.celery_backends.redis_cluster:RedisClusterBackend",  # noqa: E501
}


def register_superset_backends() -> None:
    """Register Superset-provided Celery result backends.

    Safe to call multiple times; existing third-party registrations are
    preserved unless they collide with one of the Superset aliases.
    """

    for scheme, target in SUPERSET_BACKEND_ALIASES.items():
        celery_backends.BACKEND_ALIASES.setdefault(scheme, target)


register_superset_backends()
