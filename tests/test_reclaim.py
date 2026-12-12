"""Store-level tests for cache reclamation.

These exercise the durable ledger directly (no HTTP) so the exact on-disk
state of the build that retained acknowledged rows can be fabricated, which
is the precondition for the "upgrade an affected gateway in place" scenario.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import tempfile
import time
import unittest

from gateway.app import (
    STATUS_ACKED,
    STATUS_NEW,
    Store,
)

LIMIT = 1024 * 1024


def dir_size(path: str) -> int:
    return sum(
        os.path.getsize(os.path.join(root, name))
        for root, _dirs, names in os.walk(path)
        for name in names
    )


def build_legacy_dir(data_dir: str, acked_per_machine: int,
                     machines=("WT01", "WT02", "WT03", "WT04"),
                     unacked: dict | None = None) -> None:
    """Reproduce the data directory written by the old, leaking build.

    Acknowledged batches keep their ledger rows forever (the bug), while a
    handful of unacknowledged batches keep real payload files that the new
    build must preserve, forward and never lose.
    """
    os.makedirs(os.path.join(data_dir, "payloads"), exist_ok=True)
    db = os.path.join(data_dir, "gateway.db")
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(
        """
        CREATE TABLE batches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id TEXT NOT NULL, seq INTEGER NOT NULL,
            payload_path TEXT NOT NULL, payload_size INTEGER NOT NULL,
            received_at REAL NOT NULL, status TEXT NOT NULL,
            upload_attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT, acked_at REAL, UNIQUE(machine_id, seq));
        CREATE INDEX batches_machine_seq ON batches(machine_id, seq);
        CREATE INDEX batches_status ON batches(status);
        CREATE TABLE machines (
            machine_id TEXT PRIMARY KEY,
            contiguous_acked INTEGER NOT NULL DEFAULT 0,
            next_expected_msg INTEGER, forward_disabled INTEGER NOT NULL DEFAULT 0,
            last_error TEXT, updated_at REAL);
        """
    )
    for machine in machines:
        for seq in range(1, acked_per_machine + 1):
            conn.execute(
                "INSERT INTO batches(machine_id,seq,payload_path,payload_size,"
                "received_at,status,upload_attempts,acked_at) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (machine, seq,
                 os.path.join(data_dir, "payloads", f"{machine}-{seq}.batch"),
                 150, time.time(), STATUS_ACKED, 1, time.time()),
            )
        conn.execute(
            "INSERT INTO machines(machine_id,contiguous_acked,"
            "next_expected_msg,updated_at) VALUES(?,?,?,?)",
            (machine, acked_per_machine, acked_per_machine + 1, time.time()),
        )
    for machine, seqs in (unacked or {}).items():
        for seq in seqs:
            path = os.path.join(data_dir, "payloads", f"{machine}-{seq}.batch")
            # Authentic on-disk format: the same compact JSON Store.put writes.
            payload = json.dumps(
                {"machine_id": machine, "seq": seq,
                 "samples": [{"marker": f"{machine}-{seq}"}]},
                separators=(",", ":"), ensure_ascii=False,
            ).encode("utf-8")
            with open(path, "wb") as fh:
                fh.write(payload)
            conn.execute(
                "INSERT INTO batches(machine_id,seq,payload_path,payload_size,"
                "received_at,status) VALUES(?,?,?,?,?,?)",
                (machine, seq, path, len(payload),
                 time.time(), STATUS_NEW),
            )
    conn.commit()
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    conn.close()


def seed_center_ledger(center_dir: str, acked_per_machine: int,
                       machines=("WT01", "WT02", "WT03", "WT04")) -> None:
    """Give the center simulator the batches the old gateway had confirmed.

    In the real upgrade the center already holds every acknowledged seq, so
    its ``expected_seq`` lines up exactly with the gateway's unacknowledged
    high-water batches and only those still need to be forwarded.
    """
    os.makedirs(center_dir, exist_ok=True)
    db = os.path.join(center_dir, "center.db")
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS accepted ("
        "machine_id TEXT NOT NULL, seq INTEGER NOT NULL, received_at REAL "
        "NOT NULL, body_size INTEGER NOT NULL, PRIMARY KEY (machine_id, seq))"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS settings "
        "(key TEXT PRIMARY KEY, value TEXT NOT NULL)"
    )
    for machine in machines:
        for seq in range(1, acked_per_machine + 1):
            conn.execute(
                "INSERT OR IGNORE INTO accepted"
                "(machine_id, seq, received_at, body_size) VALUES(?,?,?,?)",
                (machine, seq, time.time(), 150),
            )
    conn.commit()
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    conn.close()


class ReclaimTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="windstore-")
        self.data = os.path.join(self.tmp, "data")
        os.makedirs(self.data, exist_ok=True)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def drain_reclaim(self, store: Store, max_passes: int = 10000):
        passes = 0
        while True:
            busy = store.reclaim_once()
            passes += 1
            # Hard invariant: no maintenance step may cross the configured cap.
            self.assertLessEqual(
                dir_size(self.data), LIMIT,
                f"cache directory exceeded {LIMIT} bytes on pass {passes}",
            )
            if not busy:
                return passes
            self.assertLess(passes, max_passes, "reclamation did not converge")


class LegacyMigrationTest(ReclaimTestBase):
    def test_legacy_acked_rows_are_purged_and_capacity_restored(self):
        # Thousands of retained acknowledged batches, the mechanism behind
        # the bug report where capacity_bytes collapsed to zero on a 1 MiB
        # cache after a few thousand batches.
        build_legacy_dir(self.data, acked_per_machine=1200)
        store = Store(self.data, LIMIT)
        store.sweep()

        degraded = store.capacity()
        self.assertLess(degraded, LIMIT // 2,
                        "legacy ledger should visibly shrink capacity")

        passes = self.drain_reclaim(store)
        self.assertGreater(passes, 1)

        # Every retained row is gone and the file is compacted.
        acked = store._conn.execute(
            "SELECT COUNT(*) FROM batches WHERE status=?", (STATUS_ACKED,)
        ).fetchone()[0]
        self.assertEqual(acked, 0)
        self.assertGreater(store.capacity(), LIMIT * 3 // 4)
        self.assertLess(dir_size(self.data), LIMIT // 8)

    def test_unacked_batches_survive_migration_intact_and_ordered(self):
        build_legacy_dir(
            self.data,
            acked_per_machine=1000,
            unacked={"WT01": [1001, 1002], "WT03": [1001]},
        )
        store = Store(self.data, LIMIT)
        store.sweep()
        self.drain_reclaim(store)

        # The unacknowledged ledger rows and their payload bytes are intact
        # and remain valid forwarding payloads.
        self.assertEqual(store.pending_count("WT01"), 2)
        self.assertEqual(store.pending_count("WT03"), 1)
        first = store.next_to_send("WT01")
        body, machine, seq = store.read_payload(first["id"])
        self.assertEqual((machine, seq), ("WT01", 1001))
        self.assertEqual(json.loads(body)["samples"][0]["marker"],
                         "WT01-1001")
        second = store.next_to_send("WT03")
        body, machine, seq = store.read_payload(second["id"])
        self.assertEqual((machine, seq), ("WT03", 1001))
        self.assertEqual(json.loads(body)["machine_id"], "WT03")

    def test_retransmitted_old_batch_is_duplicate_before_and_after_purge(self):
        build_legacy_dir(self.data, acked_per_machine=500)
        store = Store(self.data, LIMIT)
        store.sweep()

        # While the legacy acked row still exists.
        created, info = store.put("WT01", 250, [])
        self.assertFalse(created)
        self.assertEqual(info["status"], STATUS_ACKED)

        self.drain_reclaim(store)

        # After the row is purged, the high-water mark keeps it idempotent:
        # no re-entry into the ledger and nothing new to forward.
        before = store._conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
        created, info = store.put("WT01", 250, [])
        self.assertFalse(created)
        after = store._conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
        self.assertEqual(before, after)
        self.assertIsNone(store.next_to_send("WT01"))

    def test_reclaim_never_exceeds_cap_even_with_payload_backlog(self):
        build_legacy_dir(
            self.data,
            acked_per_machine=1200,
            unacked={f"WT{i:02d}": [1201] for i in range(1, 5)},
        )
        store = Store(self.data, LIMIT)
        store.sweep()
        # drain_reclaim asserts the directory cap on every pass.
        self.drain_reclaim(store)
        self.assertEqual(
            store._conn.execute(
                "SELECT COUNT(*) FROM batches WHERE status!=?", (STATUS_ACKED,)
            ).fetchone()[0],
            4,
        )


class SteadyStateTest(ReclaimTestBase):
    def test_capacity_stays_stable_over_many_upload_ack_cycles(self):
        store = Store(self.data, LIMIT)
        store.sweep()
        samples = []
        # Far more cumulative batches than the ~6000 that broke the old build.
        for seq in range(1, 3001):
            created, _ = store.put("WT01", seq, [{"i": seq, "v": "x" * 16}])
            self.assertTrue(created)
            batch = store.next_to_send("WT01")
            self.assertIsNotNone(batch)
            # Simulate the center confirming the batch straight away.
            store.mark_ack(batch["id"], "WT01", seq + 1)
            if seq % 50 == 0:
                store.reclaim_once()
                samples.append((store.capacity(), dir_size(self.data)))
                self.assertLessEqual(dir_size(self.data), LIMIT)

        store.reclaim_once()
        # No ledger rows remain and the directory is tiny and bounded.
        self.assertEqual(
            store._conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0], 0
        )
        final_dir = dir_size(self.data)
        self.assertLess(final_dir, LIMIT // 8)
        # Capacity never trended downward with cumulative uploads.
        capacities = [c for c, _ in samples]
        self.assertGreater(min(capacities), LIMIT * 3 // 4)
        self.assertGreater(store.capacity(), LIMIT * 3 // 4)

    def test_purge_chunk_is_sized_to_measured_headroom(self):
        store = Store(self.data, LIMIT)
        # Empty directory: the chunk reaches the fixed cap.
        full = store._purge_chunk_size()
        self.assertEqual(full, 32)

        # Occupy almost the whole directory with a payload: the headroom
        # left for the delete WAL shrinks the chunk to one row.
        payloads = os.path.join(self.data, "payloads")
        with open(os.path.join(payloads, "big.batch"), "wb") as fh:
            fh.write(b"z" * (LIMIT - 90 * 1024))
        self.assertEqual(store._purge_chunk_size(), 1)


if __name__ == "__main__":
    unittest.main()
