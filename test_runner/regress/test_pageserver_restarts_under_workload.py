# This test spawns pgbench in a thread in the background and concurrently restarts pageserver,
# checking how client is able to transparently restore connection to pageserver
#

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from typing import TYPE_CHECKING

from fixtures.log_helper import log
from fixtures.neon_fixtures import last_flush_lsn_upload
from fixtures.utils import wait_until

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnv, PgBin


# Test restarting page server, while safekeeper and compute node keep
# running.
def test_pageserver_restarts_under_workload(neon_simple_env: NeonEnv, pg_bin: PgBin):
    env = neon_simple_env
    timeline_id = env.create_branch("test_pageserver_restarts")
    endpoint = env.endpoints.create_start("test_pageserver_restarts")
    n_restarts = 10
    scale = 10
    connstr = endpoint.connstr(options="-cstatement_timeout=360s", application_name="pgbench")
    pg_bin.run_capture(["pgbench", "-i", "-I", "dtGvp", f"-s{scale}", connstr])

    stop_pgbench = Event()

    def run_pgbench():
        log.info(f"Start a pgbench workload on pg {connstr}")
        while not stop_pgbench.is_set():
            pg_bin.run_capture(["pgbench", "-T10", connstr])

    def wait_for_pgbench():
        assert endpoint.safe_psql_scalar(
            "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE application_name = 'pgbench')"
        ), "pgbench has not started its workload yet"

    with ThreadPoolExecutor(max_workers=1) as executor:
        pgbench = executor.submit(run_pgbench)
        try:
            wait_until(wait_for_pgbench)
            for _ in range(n_restarts):
                time.sleep(1)
                if pgbench.done():
                    pgbench.result()
                env.pageserver.stop()
                env.pageserver.start()
        finally:
            stop_pgbench.set()
        pgbench.result()

    # Finish ingesting the workload and shut down the pageserver while WAL is still available.
    last_flush_lsn_upload(env, endpoint, env.initial_tenant, timeline_id)
    endpoint.stop()
    env.pageserver.assert_no_metric_errors()
    env.pageserver.snapshot_final_metrics()
    env.pageserver.stop()
