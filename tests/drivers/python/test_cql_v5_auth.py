# Copyright (C) 2026, Ferrosa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Authenticated native-protocol v5 regression using the real Python driver."""

import os

from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import Cluster


def test_seed_admin_connects_over_v5():
    """AUTH_RESPONSE and AUTH_SUCCESS switch to checksummed v5 framing."""
    cluster = Cluster(
        contact_points=[os.environ.get("FERROSA_HOST", "127.0.0.1")],
        port=int(os.environ.get("FERROSA_CQL_PORT", "9042")),
        protocol_version=5,
        auth_provider=PlainTextAuthProvider(
            username="ferrosa_admin",
            password="ferrosa_admin",
        ),
        compression=False,
        schema_metadata_enabled=False,
        token_metadata_enabled=False,
    )
    session = None
    try:
        session = cluster.connect()
        row = session.execute(
            "SELECT cluster_name FROM system.local"
        ).one()
        assert row is not None
        assert row.cluster_name
    finally:
        if session is not None:
            session.shutdown()
        cluster.shutdown()
