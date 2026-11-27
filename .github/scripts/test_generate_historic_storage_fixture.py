"""Create a PG17 compatibility fixture on the pinned historical Neon revision."""

from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path

from fixtures.common_types import TenantId
from fixtures.neon_fixtures import flush_ep_to_pageserver
from fixtures.pg_version import PgVersion
from fixtures.remote_storage import RemoteStorageKind


def test_generate_historic_storage_fixture(neon_env_builder, pg_bin, test_output_dir):
    dataset = os.environ["HISTORIC_DATA_SET"]
    tenant_id = TenantId(os.environ["HISTORIC_TENANT_ID"])
    neon_env_builder.initial_tenant = tenant_id
    neon_env_builder.pg_version = PgVersion.V17
    neon_env_builder.enable_pageserver_remote_storage(RemoteStorageKind.LOCAL_FS)
    conf = {"checkpoint_distance": "131072", "compaction_period": "0s", "gc_period": "0s"}

    if dataset == "2025-02-07-nogenerations":
        # Start without control_plane_api, as the historical generations-upgrade test did.
        env = neon_env_builder.init_configs()
        env.broker.start()
        for sk in env.safekeepers:
            sk.start()
        env.storage_controller.start()
        env.storage_controller.node_register(env.pageserver)
        env.pageserver.edit_config_toml(lambda config: config.pop("control_plane_api"))
        env.pageserver.start()
        env.storage_controller.node_configure(env.pageserver.id, {"availability": "Active"})
        _, timeline_id = env.create_tenant(
            tenant_id=tenant_id, timeline_id=env.initial_timeline, conf=conf
        )
    else:
        env = neon_env_builder.init_start(initial_tenant_conf=conf)
        timeline_id = env.initial_timeline

    endpoint = env.endpoints.create_start("main")
    endpoint.safe_psql(
        "CREATE TABLE historic_fixture (id bigint PRIMARY KEY, value text NOT NULL)"
    )
    endpoint.safe_psql(
        "INSERT INTO historic_fixture SELECT i, md5(i::text) FROM generate_series(1, 4096) i"
    )
    pageserver = env.pageserver.http_client()
    flush_ep_to_pageserver(env, endpoint, tenant_id, timeline_id)
    pageserver.timeline_checkpoint(
        tenant_id, timeline_id, wait_until_uploaded=True, force_image_layer_creation=True
    )

    endpoint.start()
    endpoint.safe_psql("UPDATE historic_fixture SET value = upper(value) WHERE id % 7 = 0")
    dump = test_output_dir / "dump.sql"
    pg_bin.run_capture(["pg_dumpall", f"--dbname={endpoint.connstr()}", f"--file={dump}"])
    flush_ep_to_pageserver(env, endpoint, tenant_id, timeline_id)
    pageserver.timeline_checkpoint(tenant_id, timeline_id, wait_until_uploaded=True)
    env.pageserver.stop()

    tenant_dir = test_output_dir / "repo/local_fs_remote_storage/pageserver/tenants" / str(tenant_id)
    if dataset == "2025-02-07-nogenerations":
        indexes = list(tenant_dir.rglob("index_part.json"))
        assert len(indexes) == 1
        index = json.loads(indexes[0].read_text())
        assert index["layer_metadata"]
        assert all(metadata.get("generation") is None for metadata in index["layer_metadata"].values())
        assert all((indexes[0].parent / layer).is_file() for layer in index["layer_metadata"])
        assert not any(re.search(r"-[0-9a-f]{8}$", path.name) for path in indexes[0].parent.iterdir())
    else:
        manifests = list(tenant_dir.glob("tenant-manifest*.json"))
        assert manifests
        for manifest in manifests:
            contents = json.loads(manifest.read_text())
            assert contents["version"] == 1
            assert "stripe_size" not in contents

    output = Path(os.environ["HISTORIC_SNAPSHOT_OUTPUT"]).absolute()
    subprocess.run(
        ["tar", "--zstd", "-cf", str(output), "-C", str(test_output_dir),
         "dump.sql", "repo/local_fs_remote_storage/pageserver"],
        check=True,
    )
