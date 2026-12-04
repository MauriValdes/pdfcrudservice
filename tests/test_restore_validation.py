import pytest
from bson import ObjectId
import hashlib
import json
import time


@pytest.mark.asyncio
async def test_iter_keyset_reads_all_rows_in_bounded_batches():
    from src.maintenance.restore_validation import RestoredMongoValidator

    ids = [ObjectId() for _ in range(7)]

    class Cursor:
        def __init__(self, rows):
            self.rows, self.limit_n = rows, None
        def sort(self, *_): return self
        def limit(self, n): self.limit_n = n; return self
        def batch_size(self, n): self.batch_n = n; return self
        async def to_list(self, length=None): return self.rows[:length]
        def __aiter__(self):
            async def rows():
                for row in self.rows[:self.limit_n]:
                    yield row
            return rows()

    class Collection:
        def __init__(self): self.queries, self.limits = [], []
        def find(self, query, projection=None):
            self.queries.append(query)
            last = query.get("_id", {}).get("$gt")
            rows = [{"_id": i} for i in ids if last is None or i > last]
            return Cursor(rows).sort([("_id", 1)]).limit(2)

    collection = Collection()
    validator = object.__new__(RestoredMongoValidator)
    validator.batch_size = 2
    seen = [row["_id"] async for row in validator._iter(collection)]
    assert seen == ids
    assert len(collection.queries) == 5  # four nonempty pages plus bounded EOF probe
    assert all(query == {} or "$gt" in query["_id"] for query in collection.queries)


@pytest.mark.asyncio
async def test_preflight_receives_the_effective_database_and_gridfs_connection(valid_validator):
    class BoundPreflight:
        async def inspect(self, target, *, db, gridfs_db):
            assert db is valid_validator.db
            assert gridfs_db is valid_validator.db
            return await _GoodPreflight().inspect(target, db=db, gridfs_db=gridfs_db)

    valid_validator.gridfs.db = valid_validator.db
    valid_validator.preflight = BoundPreflight()
    await valid_validator._verified_preflight()


@pytest.mark.asyncio
async def test_restore_evidence_without_exact_execution_id_is_rejected(valid_validator):
    from src.maintenance.restore_validation import RestoreValidationError
    evidence = json.loads(valid_validator.evidence_path.read_text(encoding="utf-8"))
    evidence.pop("restore_run_id")
    valid_validator.evidence_path.write_text(json.dumps(evidence), encoding="utf-8")
    with pytest.raises(RestoreValidationError, match="evidence"):
        await valid_validator.validate()


def test_restore_validator_contract_is_separate_and_read_only():
    from src.maintenance.restore_validation import (
        RestoreValidationPreflight,
        RestoredMongoValidator,
    )

    assert RestoreValidationPreflight
    assert RestoredMongoValidator


@pytest.mark.asyncio
async def test_preflight_rejects_caller_identity_or_unisolated_destination(tmp_path):
    from src.maintenance.restore_validation import (
        RestoreValidationError,
        RestoredMongoValidator,
    )

    class DB:
        name = "processed_pdfs"
        client = object()
    db = DB()

    class Preflight:
        async def inspect(self, target, *, db, gridfs_db):
            return {
                "instance_id": target["instance_id"], "database": target["database"],
                "isolated": False, "source_reachable": False, "api_active": False,
                "worker_active": False, "maintenance_active": False,
                "recovery_pending": False, "endpoint": "localhost",
                "authenticated_user": "auditor", "read_only_role": True,
                "effective_database": db.name, "effective_endpoint": "localhost",
                "effective_user": "auditor", "effective_db": db,
                "effective_gridfs_db": gridfs_db, "effective_client": db.client,
            }

    validator = RestoredMongoValidator(
        db=db, target={"instance_id": "restore-1", "source_instance_id": "source",
                         "database": "processed_pdfs", "uri": "mongodb://auditor@localhost",
                         "restore_lock_path": tmp_path / "shared.lock"},
        allowlist={"restore-1"}, evidence_path=tmp_path / "evidence.json",
        report_path=tmp_path / "report.json", preflight=Preflight(),
        gridfs=_EmptyGridFS(db), operator_lock_path=tmp_path / "shared.lock",
    )
    with pytest.raises(RestoreValidationError):
        await validator.validate()
    assert not (tmp_path / "report.json").exists()


@pytest.mark.asyncio
async def test_approval_without_report_fails_closed_and_does_not_enable_processing(tmp_path):
    from src.maintenance.restore_validation import (
        RestoreValidationError,
        RestoredMongoValidator,
    )

    class DB:
        name = "processed_pdfs"
        client = object()
    db = DB()

    class Preflight:
        async def inspect(self, target, *, db, gridfs_db):
            return {
                "instance_id": target["instance_id"], "database": target["database"],
                "isolated": True, "source_reachable": False, "api_active": False,
                "worker_active": False, "maintenance_active": False,
                "recovery_pending": False, "endpoint": "localhost",
                "authenticated_user": "auditor", "read_only_role": True,
                "effective_database": db.name, "effective_endpoint": "localhost",
                "effective_user": "auditor", "effective_db": db,
                "effective_gridfs_db": gridfs_db, "effective_client": db.client,
            }

    validator = RestoredMongoValidator(
        db=db, target={"instance_id": "restore-1", "source_instance_id": "source",
                         "database": "processed_pdfs", "uri": "mongodb://auditor@localhost",
                         "restore_lock_path": tmp_path / "shared.lock"},
        allowlist={"restore-1"}, evidence_path=tmp_path / "evidence.json",
        report_path=tmp_path / "absent.json", preflight=Preflight(),
        gridfs=_EmptyGridFS(db), operator_lock_path=tmp_path / "shared.lock",
    )
    with pytest.raises(RestoreValidationError):
        await validator.approve("not-a-report", confirmation="yes")
    assert not (tmp_path / "absent.json").exists()


class _ReadCursor:
    def __init__(self, rows): self.rows, self.limit_n = rows, None
    def sort(self, keys):
        for key, direction in reversed(keys):
            self.rows.sort(key=lambda row: _bson_sort_key(row.get(key)), reverse=direction < 0)
        return self
    def limit(self, n): self.limit_n = n; return self
    def batch_size(self, n): self.batch_n = n; return self
    async def to_list(self, length=None): return self.rows[:min(length or len(self.rows), self.limit_n or len(self.rows))]
    def __aiter__(self):
        async def rows():
            for row in self.rows[:self.limit_n]:
                yield row
        return rows()


class _ReadOnlyCollection:
    def __init__(self, name, rows, indexes):
        self.name, self.rows, self.indexes = name, rows, indexes
    def find(self, query, projection=None):
        rows = list(self.rows)
        for key, value in query.items():
            if key == "_id" and isinstance(value, dict) and "$gt" in value:
                last = value["$gt"]
                rows = [r for r in rows if type(r["_id"]) is type(last)
                        and r["_id"] > last]
            elif "." in key:
                parent, child = key.split(".", 1)
                rows = [r for r in rows if isinstance(r.get(parent), dict)
                        and r[parent].get(child) == value]
            else:
                rows = [r for r in rows if r.get(key) == value]
        return _ReadCursor([self._project(row, projection) for row in rows])
    def list_indexes(self): return _ReadCursor(self.indexes)
    async def find_one(self, query, projection=None):
        row = next((r for r in self.rows if all(r.get(k) == v for k, v in query.items())), None)
        return self._project(row, projection) if row is not None else None
    @staticmethod
    def _project(row, projection):
        if not projection:
            return dict(row)
        result = {key: row[key] for key, include in projection.items()
                  if include == 1 and key in row}
        if "content_type" in projection:
            result["content_type"] = (
                "string" if isinstance(row.get("content"), str) else "missing"
            )
        return result
    async def count_documents(self, query, limit=None):
        return min(limit or 10**9, sum(all(r.get(k) == v for k, v in query.items()) for r in self.rows))
    def create_index(self, *a, **kw): raise AssertionError("MongoDB write attempted")
    def insert_one(self, *a, **kw): raise AssertionError("MongoDB write attempted")
    def update_one(self, *a, **kw): raise AssertionError("MongoDB write attempted")
    def delete_one(self, *a, **kw): raise AssertionError("MongoDB write attempted")
    def delete_many(self, *a, **kw): raise AssertionError("MongoDB write attempted")
    def __getattr__(self, name):
        if name in {
            "insert_many", "update_many", "replace_one", "find_one_and_update",
            "create_indexes", "drop_index", "drop", "bulk_write",
        }:
            raise AssertionError("MongoDB mutation attempted")
        raise AttributeError(name)


def _bson_sort_key(value):
    if isinstance(value, str):
        return (5, value)
    if isinstance(value, ObjectId):
        return (7, value.binary)
    return (10, str(value))


class _ReadOnlyDB:
    name = "processed_pdfs"
    def __init__(self):
        self.client = object()
        def idx(name, key, unique=False):
            return {"name": name, "key": dict(key), "unique": unique}
        self.collections = {
            "processed_pdfs": _ReadOnlyCollection("processed_pdfs", [], [
                idx("checksum_unique", [("checksum", 1)], True),
                idx("pending_jobs_idx", [("status", 1), ("next_retry_at", 1), ("created_at", 1)]),
                idx("expired_leases_idx", [("status", 1), ("lease_until", 1)]),
            ]),
            "fs.files": _ReadOnlyCollection("fs.files", [], [
                idx("filename_1_uploadDate_1", [("filename", 1), ("uploadDate", 1)]),
            ]),
            "fs.chunks": _ReadOnlyCollection("fs.chunks", [], [
                idx("files_id_1_n_1", [("files_id", 1), ("n", 1)], True),
            ]),
        }
    def __getitem__(self, name): return self.collections[name]
    async def list_collection_names(self): return list(self.collections)


class _GoodPreflight:
    async def inspect(self, target, *, db, gridfs_db):
        assert db is gridfs_db
        return {"instance_id": target["instance_id"], "database": target["database"],
                "isolated": True, "source_reachable": False, "api_active": False,
                "worker_active": False, "maintenance_active": False,
                "recovery_pending": False, "endpoint": "localhost",
                "authenticated_user": "auditor", "read_only_role": True,
                "effective_database": db.name, "effective_endpoint": "localhost",
                "effective_user": "auditor", "effective_db": db,
                "effective_gridfs_db": gridfs_db, "effective_client": db.client}


class _EmptyGridFS:
    def __init__(self, db=None): self.db = db
    async def iter_read_chunks(self, *a, **kw):
        if False: yield b""


class _BytesGridFS:
    def __init__(self, content): self.content = content
    async def iter_read_chunks(self, file_id, *, block_size):
        for offset in range(0, len(self.content), block_size):
            yield self.content[offset:offset + block_size]


def _put_valid_pending(validator, content=b"pdf-data"):
    from datetime import datetime, timezone
    db = validator.db
    doc_id, file_id = ObjectId(), ObjectId()
    checksum = hashlib.sha256(content).hexdigest()
    now = datetime.now(timezone.utc)
    db["processed_pdfs"].rows = [{
        "_id": doc_id, "filename": "sample.pdf", "status": "pending",
        "checksum": checksum, "size_bytes": len(content), "file_id": file_id,
        "created_at": now, "updated_at": now, "attempt_count": 0,
    }]
    db["fs.files"].rows = [{
        "_id": file_id, "filename": "sample.pdf", "length": len(content),
        "chunkSize": 255, "uploadDate": now,
        "metadata": {"document_id": str(doc_id), "checksum": checksum},
    }]
    db["fs.chunks"].rows = [{"_id": ObjectId(), "files_id": file_id, "n": 0,
                             "data": content}]
    validator.gridfs = _BytesGridFS(content)
    validator.gridfs.db = db
    return doc_id, file_id, content


@pytest.fixture
def valid_validator(tmp_path):
    from src.maintenance.offline_maintenance import DurableJournal, Phase
    from src.maintenance.restore_validation import RestoredMongoValidator

    sha = hashlib.sha256(b"backup").hexdigest()
    target = {"instance_id": "restore-1", "source_instance_id": "source",
              "database": "processed_pdfs", "uri": "mongodb://auditor@localhost",
              "backup": "backup-1", "backup_sha256": sha,
              "restore_lock_path": tmp_path / "operator.lock"}
    evidence_path = tmp_path / "restore.json"
    evidence_path.write_text(json.dumps({
        "status": "completed", "target_instance_id": target["instance_id"],
        "database": target["database"], "backup": target["backup"], "sha256": sha,
        "completed_at": time.time(), "restore_run_id": "restore-run-1",
        "processing_enabled": False,
        "restore_lock_path": str((tmp_path / "operator.lock").resolve()),
    }), encoding="utf-8")
    restore_journal = DurableJournal(str(evidence_path) + ".journal.jsonl")
    restore_journal.append(
        "restore-run-1", Phase.PREFLIGHT, "run_started", operation="isolated_restore",
    )
    restore_journal.append(
        "restore-run-1", Phase.PREFLIGHT, "restore_completed",
        target_instance_id=target["instance_id"], database=target["database"],
        backup=target["backup"], backup_sha256=sha,
    )
    db = _ReadOnlyDB()
    return RestoredMongoValidator(
        db=db, target=target, allowlist={"restore-1"},
        evidence_path=evidence_path, report_path=tmp_path / "report.json",
        audit_journal_path=tmp_path / "audit.jsonl",
        operator_lock_path=tmp_path / "operator.lock",
        preflight=_GoodPreflight(), gridfs=_EmptyGridFS(db), batch_size=2,
    )


@pytest.mark.asyncio
async def test_valid_empty_restore_journals_report_and_approval_keeps_processing_disabled(valid_validator):
    report = await valid_validator.validate()
    assert report["eligible_for_approval"] is True
    confirmation = (
        f"APPROVE {report['instance_id']}/{report['database']} "
        f"{report['backup_sha256']} {report['validation_id']}"
    )
    result = await valid_validator.approve(report["validation_id"], confirmation=confirmation)
    assert result["status"] == "approved_for_manual_resume"
    assert result["processing_enabled"] is False
    assert result["validation_id"] == report["validation_id"]


@pytest.mark.asyncio
async def test_report_tampering_with_recomputed_embedded_hash_is_rejected(valid_validator):
    from src.maintenance.restore_validation import RestoreValidationError

    report = await valid_validator.validate()
    path = valid_validator.report_path
    altered = json.loads(path.read_text(encoding="utf-8"))
    altered["counts"]["documents"] = 999
    altered["report_sha256"] = valid_validator._report_hash(altered)
    path.write_text(json.dumps(altered), encoding="utf-8")
    confirmation = (
        f"APPROVE {report['instance_id']}/{report['database']} "
        f"{report['backup_sha256']} {report['validation_id']}"
    )
    with pytest.raises(RestoreValidationError):
        await valid_validator.approve(report["validation_id"], confirmation=confirmation)


@pytest.mark.asyncio
async def test_wrong_confirmation_is_rejected(valid_validator):
    from src.maintenance.restore_validation import RestoreValidationError
    report = await valid_validator.validate()
    with pytest.raises(RestoreValidationError):
        await valid_validator.approve(report["validation_id"], confirmation="APPROVE")


@pytest.mark.asyncio
async def test_validation_inspects_documents_across_pages_and_caps_samples(valid_validator):
    coll = valid_validator.db["processed_pdfs"]
    coll.rows = [
        {"_id": ObjectId(), "filename": f"{n}.pdf", "status": "uploading",
         "checksum": hashlib.sha256(str(n).encode()).hexdigest(), "size_bytes": 1}
        for n in range(7)
    ]
    report = await valid_validator.validate()
    assert report["counts"]["documents"] == 7
    assert report["anomaly_counts"]["uploading.recoverable_reservation"] == 7
    assert len(report["details"]) <= valid_validator.max_details


@pytest.mark.asyncio
async def test_invalid_status_and_missing_index_are_reported_not_repaired(valid_validator):
    coll = valid_validator.db["processed_pdfs"]
    coll.rows = [{"_id": ObjectId(), "filename": "x.pdf", "status": "invented",
                  "checksum": "0" * 64, "size_bytes": 1}]
    coll.indexes = [i for i in coll.indexes if i["name"] != "checksum_unique"]
    report = await valid_validator.validate()
    assert report["anomaly_counts"]["document.invalid_status"] == 1
    assert report["anomaly_counts"]["index.missing_or_incompatible"] == 1
    assert report["eligible_for_approval"] is False


@pytest.mark.asyncio
async def test_index_listing_failure_is_not_misreported_as_missing_index(valid_validator):
    collection = valid_validator.db["processed_pdfs"]

    def fail_to_list_indexes():
        raise RuntimeError("authorization details must not be persisted")

    collection.list_indexes = fail_to_list_indexes
    report = await valid_validator.validate()

    assert report["indexes"]["processed_pdfs.checksum_unique"] is None
    assert report["anomaly_counts"]["index.inspection_failed"] == 3
    assert report["anomaly_counts"].get("index.missing_or_incompatible", 0) == 0
    assert report["details"][0]["error_type"] == "RuntimeError"
    assert "authorization details" not in json.dumps(report)
    assert report["eligible_for_approval"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("content", "expected_anomaly"),
    [(b"pdf-data", None), (b"bad", "gridfs.chunk_length_mismatch")],
)
async def test_gridfs_stream_is_hashed_and_chunk_contract_checked(
    valid_validator, content, expected_anomaly
):
    from datetime import datetime, timezone
    db = valid_validator.db
    doc_id, file_id = ObjectId(), ObjectId()
    checksum = hashlib.sha256(b"pdf-data").hexdigest()
    db["processed_pdfs"].rows = [{
        "_id": doc_id, "filename": "sample.pdf", "status": "pending",
        "checksum": checksum, "size_bytes": 8, "file_id": file_id,
        "created_at": datetime.now(timezone.utc), "updated_at": datetime.now(timezone.utc),
    }]
    db["fs.files"].rows = [{
        "_id": file_id, "filename": "sample.pdf", "length": 8, "chunkSize": 255,
        "metadata": {"document_id": str(doc_id), "checksum": checksum},
        "uploadDate": datetime.now(timezone.utc),
    }]
    db["fs.chunks"].rows = [{"_id": ObjectId(), "files_id": file_id, "n": 0,
                             "data": content}]
    valid_validator.gridfs = _BytesGridFS(b"pdf-data")
    valid_validator.gridfs.db = db
    report = await valid_validator.validate()
    if expected_anomaly is None:
        assert report["eligible_for_approval"] is True
    else:
        assert report["anomaly_counts"][expected_anomaly] >= 1
        assert report["eligible_for_approval"] is False


@pytest.mark.asyncio
async def test_orphan_gridfs_file_and_chunk_are_classified(valid_validator):
    db = valid_validator.db
    fid = ObjectId()
    db["fs.files"].rows = [{
        "_id": fid, "filename": "orphan.pdf", "length": 1, "chunkSize": 255,
        "metadata": {},
    }]
    db["fs.chunks"].rows = [
        {"_id": ObjectId(), "files_id": fid, "n": 0, "data": b"x"},
        {"_id": ObjectId(), "files_id": ObjectId(), "n": 0, "data": b"x"},
    ]
    report = await valid_validator.validate()
    assert report["anomaly_counts"]["gridfs.orphan_file"] == 1
    assert report["anomaly_counts"]["gridfs.orphan_chunk"] == 1
    assert report["eligible_for_approval"] is False


@pytest.mark.asyncio
async def test_uploading_processing_expiry_and_historical_completed_are_distinguished(valid_validator):
    from datetime import datetime, timedelta, timezone
    checksum = hashlib.sha256(b"x").hexdigest()
    valid_validator.db["processed_pdfs"].rows = [
        {"_id": ObjectId(), "filename": "upload.pdf", "status": "uploading",
         "checksum": checksum, "size_bytes": 1, "created_at": datetime.now(timezone.utc),
         "updated_at": datetime.now(timezone.utc)},
        {"_id": ObjectId(), "filename": "processing.pdf", "status": "processing",
         "checksum": checksum, "size_bytes": 1, "worker_id": "worker",
         "fencing_token": "fence", "processing_cycle_id": "cycle",
         "lease_until": datetime.now(timezone.utc) - timedelta(hours=1),
         "heartbeat_at": datetime.now(timezone.utc), "processing_cycle_started_at": datetime.now(timezone.utc),
         "created_at": datetime.now(timezone.utc), "updated_at": datetime.now(timezone.utc)},
        {"_id": ObjectId(), "filename": "legacy.pdf", "status": "completed",
         "checksum": checksum, "size_bytes": 1, "created_at": datetime.now(timezone.utc),
         "updated_at": datetime.now(timezone.utc), "content": "ok", "page_count": 1,
         "content_type": "string", "completed_at": datetime.now(timezone.utc)},
    ]
    report = await valid_validator.validate()
    assert report["anomaly_counts"]["uploading.recoverable_reservation"] == 1
    assert report["legitimate_pending_counts"]["processing.expired_lease_recoverable"] == 1
    assert report["legitimate_pending_counts"][
        "completed.historical_without_gridfs"
    ] == 1
    assert report["eligible_for_approval"] is False


@pytest.mark.asyncio
async def test_approval_rejects_corrupt_journal_and_lost_isolation(valid_validator):
    from src.maintenance.restore_validation import RestoreValidationError
    report = await valid_validator.validate()
    confirmation = (
        f"APPROVE {report['instance_id']}/{report['database']} "
        f"{report['backup_sha256']} {report['validation_id']}"
    )
    class LostIsolation:
        async def inspect(self, target, *, db, gridfs_db):
            result = await _GoodPreflight().inspect(target, db=db, gridfs_db=gridfs_db)
            result["worker_active"] = True
            return result
    valid_validator.preflight = LostIsolation()
    with pytest.raises(RestoreValidationError):
        await valid_validator.approve(report["validation_id"], confirmation=confirmation)
    valid_validator.preflight = _GoodPreflight()
    valid_validator.audit_journal_path.write_text("tampered\n", encoding="utf-8")
    with pytest.raises(RestoreValidationError):
        await valid_validator.approve(report["validation_id"], confirmation=confirmation)


@pytest.mark.asyncio
async def test_missing_audit_journal_rejects_approval(valid_validator):
    from src.maintenance.restore_validation import RestoreValidationError
    report = await valid_validator.validate()
    valid_validator.audit_journal_path.unlink()
    confirmation = (
        f"APPROVE {report['instance_id']}/{report['database']} "
        f"{report['backup_sha256']} {report['validation_id']}"
    )
    with pytest.raises(RestoreValidationError):
        await valid_validator.approve(report["validation_id"], confirmation=confirmation)


@pytest.mark.asyncio
async def test_mid_scan_read_failure_makes_validation_incomplete(valid_validator):
    class FailsOnEndProbe(_ReadOnlyCollection):
        def __init__(self, *args):
            super().__init__(*args)
            self.reads = 0
        def find(self, query, projection=None):
            self.reads += 1
            if self.reads == 3:
                raise OSError("synthetic read failure")
            return super().find(query, projection)
    original = valid_validator.db["processed_pdfs"]
    docs = [
        {"_id": ObjectId(), "filename": f"{n}.pdf", "status": "completed",
         "checksum": hashlib.sha256(str(n).encode()).hexdigest(), "size_bytes": 1}
        for n in range(2)
    ]
    valid_validator.db.collections["processed_pdfs"] = FailsOnEndProbe(
        "processed_pdfs", docs, original.indexes
    )
    valid_validator.batch_size = 1
    report = await valid_validator.validate()
    assert report["result"] == "incomplete"
    assert report["eligible_for_approval"] is False


@pytest.mark.asyncio
async def test_preflight_rejects_a_different_effective_client(valid_validator):
    from src.maintenance.restore_validation import RestoreValidationError
    class WrongClient:
        async def inspect(self, target, *, db, gridfs_db):
            result = await _GoodPreflight().inspect(target, db=db, gridfs_db=gridfs_db)
            result["effective_db"] = _ReadOnlyDB()
            return result
    valid_validator.preflight = WrongClient()
    with pytest.raises(RestoreValidationError):
        await valid_validator._verified_preflight()


@pytest.mark.asyncio
async def test_isolation_loss_at_end_of_scan_prevents_report_persistence(valid_validator):
    from src.maintenance.restore_validation import RestoreValidationError
    class ChangesIsolation:
        def __init__(self): self.calls = 0
        async def inspect(self, target, *, db, gridfs_db):
            self.calls += 1
            result = await _GoodPreflight().inspect(target, db=db, gridfs_db=gridfs_db)
            if self.calls >= 2:
                result["maintenance_active"] = True
            return result
    valid_validator.preflight = ChangesIsolation()
    with pytest.raises(RestoreValidationError):
        await valid_validator.validate()
    assert not valid_validator.report_path.exists()


@pytest.mark.asyncio
async def test_new_restore_of_same_backup_invalidates_old_approval(valid_validator):
    from src.maintenance.offline_maintenance import DurableJournal, Phase
    from src.maintenance.restore_validation import RestoreValidationError
    report = await valid_validator.validate()
    journal_path = valid_validator.evidence_path.with_suffix(
        valid_validator.evidence_path.suffix + ".journal.jsonl"
    )
    DurableJournal(journal_path).append(
        "restore-run-2", Phase.PREFLIGHT, "run_started", operation="isolated_restore",
    )
    DurableJournal(journal_path).append(
        "restore-run-2", Phase.PREFLIGHT, "restore_completed",
        target_instance_id=report["instance_id"], database=report["database"],
        backup=report["backup"], backup_sha256=report["backup_sha256"],
    )
    evidence = json.loads(valid_validator.evidence_path.read_text(encoding="utf-8"))
    evidence["restore_run_id"] = "restore-run-2"
    valid_validator.evidence_path.write_text(json.dumps(evidence), encoding="utf-8")
    confirmation = (
        f"APPROVE {report['instance_id']}/{report['database']} "
        f"{report['backup_sha256']} {report['validation_id']}"
    )
    with pytest.raises(RestoreValidationError, match="changed|validates"):
        await valid_validator.approve(report["validation_id"], confirmation=confirmation)


@pytest.mark.asyncio
async def test_later_incomplete_restore_run_blocks_validation(valid_validator):
    from src.maintenance.offline_maintenance import DurableJournal, Phase
    from src.maintenance.restore_validation import RestoreValidationError
    journal_path = valid_validator.evidence_path.with_suffix(
        valid_validator.evidence_path.suffix + ".journal.jsonl"
    )
    DurableJournal(journal_path).append(
        "restore-run-later", Phase.PREFLIGHT, "run_started",
        operation="isolated_restore",
    )
    with pytest.raises(RestoreValidationError, match="journal"):
        await valid_validator.validate()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "replacement"),
    [
        ("target_instance_id", "other-instance"),
        ("database", "other-db"),
        ("backup", "other-backup"),
        ("sha256", "0" * 64),
        ("restore_run_id", "other-run"),
    ],
)
async def test_restore_evidence_identity_mismatches_fail_closed(
    valid_validator, field, replacement
):
    from src.maintenance.restore_validation import RestoreValidationError
    evidence = json.loads(valid_validator.evidence_path.read_text(encoding="utf-8"))
    evidence[field] = replacement
    valid_validator.evidence_path.write_text(json.dumps(evidence), encoding="utf-8")
    with pytest.raises(RestoreValidationError):
        await valid_validator.validate()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "replacement"),
    [
        ("target_instance_id", "wrong-instance"),
        ("database", "wrong-db"),
        ("backup", "wrong-backup"),
        ("backup_sha256", "0" * 64),
    ],
)
async def test_restore_completion_journal_identity_mismatches_fail_closed(
    valid_validator, field, replacement
):
    from src.maintenance.offline_maintenance import DurableJournal, Phase
    from src.maintenance.restore_validation import RestoreValidationError
    evidence = json.loads(valid_validator.evidence_path.read_text(encoding="utf-8"))
    evidence["restore_run_id"] = "restore-run-2"
    valid_validator.evidence_path.write_text(json.dumps(evidence), encoding="utf-8")
    journal_path = valid_validator.evidence_path.with_suffix(
        valid_validator.evidence_path.suffix + ".journal.jsonl"
    )
    DurableJournal(journal_path).append(
        "restore-run-2", Phase.PREFLIGHT, "run_started", operation="isolated_restore",
    )
    fields = {
        "target_instance_id": evidence["target_instance_id"],
        "database": evidence["database"], "backup": evidence["backup"],
        "backup_sha256": evidence["sha256"],
    }
    fields[field] = replacement
    DurableJournal(journal_path).append(
        "restore-run-2", Phase.PREFLIGHT, "restore_completed", **fields,
    )
    with pytest.raises(RestoreValidationError, match="journal"):
        await valid_validator.validate()


@pytest.mark.asyncio
async def test_gridfs_missing_checksum_and_metadata_anomalies(valid_validator):
    doc_id, file_id, content = _put_valid_pending(valid_validator)
    valid_validator.db["fs.files"].rows.clear()
    report = await valid_validator.validate()
    assert report["anomaly_counts"]["gridfs.file_missing"] == 1

    doc_id, file_id, content = _put_valid_pending(valid_validator)
    valid_validator.gridfs = _BytesGridFS(b"pdg-data")
    valid_validator.gridfs.db = valid_validator.db
    report = await valid_validator.validate()
    assert report["anomaly_counts"]["gridfs.content_checksum_mismatch"] >= 1

    valid_validator.db["fs.files"].rows[0]["metadata"]["document_id"] = str(ObjectId())
    report = await valid_validator.validate()
    assert report["anomaly_counts"]["gridfs.metadata_mismatch"] == 1
    assert report["eligible_for_approval"] is False


@pytest.mark.asyncio
async def test_pending_upload_owner_tokens_are_historical_not_gridfs_identity(
    valid_validator,
):
    _put_valid_pending(valid_validator)
    document = valid_validator.db["processed_pdfs"].rows[0]
    metadata = valid_validator.db["fs.files"].rows[0]["metadata"]
    document.update(
        upload_owner_id="reconciled-owner",
        upload_fencing_token="reconciled-fence",
    )
    metadata.update(
        upload_owner_id="original-upload-owner",
        upload_fencing_token="original-upload-fence",
    )

    report = await valid_validator.validate()
    assert report["anomaly_counts"].get("gridfs.metadata_mismatch", 0) == 0
    assert report["eligible_for_approval"] is True


@pytest.mark.asyncio
async def test_uploading_owner_tokens_must_match_gridfs_metadata(valid_validator):
    _put_valid_pending(valid_validator)
    document = valid_validator.db["processed_pdfs"].rows[0]
    metadata = valid_validator.db["fs.files"].rows[0]["metadata"]
    document.update(
        status="uploading",
        upload_owner_id="active-owner",
        upload_fencing_token="active-fence",
    )
    metadata.update(
        upload_owner_id="stale-owner",
        upload_fencing_token="stale-fence",
    )

    report = await valid_validator.validate()
    assert report["anomaly_counts"]["gridfs.metadata_mismatch"] == 2
    assert report["eligible_for_approval"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("numbers", "expected"),
    [([], "gridfs.chunk_count_mismatch"),
     ([0, 0], "gridfs.chunk_sequence_mismatch"),
     ([0, 2], "gridfs.chunk_sequence_mismatch")],
)
async def test_missing_duplicate_and_out_of_sequence_chunks(valid_validator, numbers, expected):
    _, fid, content = _put_valid_pending(valid_validator)
    valid_validator.db["fs.chunks"].rows = [
        {"_id": ObjectId(), "files_id": fid, "n": n, "data": content}
        for n in numbers
    ]
    report = await valid_validator.validate()
    assert report["anomaly_counts"][expected] >= 1
    assert report["eligible_for_approval"] is False


@pytest.mark.asyncio
async def test_approval_succeeds_for_coherent_nonempty_gridfs_inventory(valid_validator):
    _put_valid_pending(valid_validator)
    report = await valid_validator.validate()
    assert report["eligible_for_approval"] is True
    confirmation = (
        f"APPROVE {report['instance_id']}/{report['database']} "
        f"{report['backup_sha256']} {report['validation_id']}"
    )
    approval = await valid_validator.approve(report["validation_id"], confirmation=confirmation)
    assert approval["processing_enabled"] is False


@pytest.mark.asyncio
async def test_real_restore_evidence_flows_through_validation_and_approval(tmp_path):
    from tests.test_backup_restore import make_restore, setup_backup, target as restore_target
    from src.maintenance.restore_validation import RestoredMongoValidator
    root, backup, manifest = setup_backup(tmp_path)
    restore = make_restore(tmp_path, root)
    restore_target_value = restore_target()
    restore_result = restore.restore(
        backup, restore_target_value,
        confirmation=restore.confirmation(
            restore_target_value, backup, manifest["sha256"]
        ),
        services_stopped=True,
    )
    assert restore_result["status"] == "completed"

    db = _ReadOnlyDB()
    validator_target = {
        "instance_id": restore_target_value.instance_id,
        "source_instance_id": restore_target_value.source_instance_id,
        "database": restore_target_value.database,
        "uri": "mongodb://auditor@isolated:27017/processed_pdfs",
        "backup": backup.name, "backup_sha256": manifest["sha256"],
        "restore_lock_path": restore.lock_path,
    }

    class BoundReadPreflight:
        async def inspect(self, target_data, *, db: object, gridfs_db):
            assert gridfs_db is db
            return {
                "instance_id": target_data["instance_id"],
                "database": target_data["database"], "isolated": True,
                "source_reachable": False, "api_active": False,
                "worker_active": False, "maintenance_active": False,
                "recovery_pending": False, "endpoint": "isolated:27017",
                "authenticated_user": "auditor", "read_only_role": True,
                "effective_database": db.name, "effective_endpoint": "isolated:27017",
                "effective_user": "auditor", "effective_db": db,
                "effective_gridfs_db": gridfs_db, "effective_client": db.client,
            }

    validator = RestoredMongoValidator(
        db=db, target=validator_target, allowlist={restore_target_value.instance_id},
        evidence_path=restore.evidence_path, report_path=tmp_path / "validated.json",
        audit_journal_path=tmp_path / "validation-audit.jsonl",
        operator_lock_path=restore.lock_path, preflight=BoundReadPreflight(),
        gridfs=_EmptyGridFS(db), batch_size=2,
    )
    _put_valid_pending(validator)
    report = await validator.validate()
    assert report["eligible_for_approval"] is True
    assert report["counts"]["documents"] == 1
    assert report["restore_run_id"] == restore_result["restore_run_id"]
    confirmation = (
        f"APPROVE {report['instance_id']}/{report['database']} "
        f"{report['backup_sha256']} {report['validation_id']}"
    )
    approval = await validator.approve(report["validation_id"], confirmation=confirmation)
    assert approval["processing_enabled"] is False
    assert restore_result["processing_enabled"] is False
    second_restore = restore.restore(
        backup, restore_target_value,
        confirmation=restore.confirmation(
            restore_target_value, backup, manifest["sha256"]
        ),
        services_stopped=True,
    )
    assert second_restore["restore_run_id"] != report["restore_run_id"]
    from src.maintenance.restore_validation import RestoreValidationError
    with pytest.raises(RestoreValidationError):
        await validator.approve(report["validation_id"], confirmation=confirmation)


@pytest.mark.asyncio
@pytest.mark.parametrize("collection_name", ["processed_pdfs", "fs.chunks"])
async def test_mixed_bson_ids_are_detected_by_coverage(valid_validator, collection_name):
    collection = valid_validator.db[collection_name]
    if collection_name == "processed_pdfs":
        collection.rows = [
            {"_id": "string-id", "filename": "legacy", "status": "invalid"},
            {"_id": ObjectId(), "filename": "also-legacy", "status": "invalid"},
        ]
    else:
        collection.rows = [
            {"_id": "string-id", "files_id": ObjectId(), "n": 0, "data": b"x"},
            {"_id": ObjectId(), "files_id": ObjectId(), "n": 0, "data": b"x"},
        ]
    valid_validator.batch_size = 1
    report = await valid_validator.validate()
    assert report["result"] == "incomplete"
    assert report["eligible_for_approval"] is False
    assert report["anomaly_counts"]["inspection.coverage_mismatch"] >= 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "index",
    [
        {"name": "checksum_unique", "key": {"status": 1, "checksum": 1}, "unique": True},
        {"name": "checksum_unique", "key": {"checksum": 1}, "unique": False},
        {"name": "checksum_unique", "key": {"checksum": 1}, "unique": True,
         "sparse": True},
    ],
)
async def test_index_order_keys_and_options_are_checked(valid_validator, index):
    collection = valid_validator.db["processed_pdfs"]
    collection.indexes = [i for i in collection.indexes if i["name"] != "checksum_unique"]
    collection.indexes.append(index)
    report = await valid_validator.validate()
    assert report["anomaly_counts"]["index.missing_or_incompatible"] == 1
    assert report["eligible_for_approval"] is False


@pytest.mark.asyncio
async def test_completed_cleanup_and_inconsistent_absence_are_distinguished(valid_validator):
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)
    checksum = hashlib.sha256(b"x").hexdigest()
    completed = {
        "_id": ObjectId(), "filename": "done.pdf", "status": "completed",
        "checksum": checksum, "size_bytes": 1, "file_id": ObjectId(),
        "created_at": now, "updated_at": now, "completed_at": now,
        "content": "text", "content_type": "string", "page_count": 1,
        "original_cleanup_status": "completed",
        "original_deleted_at": now,
    }
    valid_validator.db["processed_pdfs"].rows = [completed]
    report = await valid_validator.validate()
    assert report["legitimate_pending_counts"]["completed.original_cleaned"] == 1
    assert report["eligible_for_approval"] is True

    inconsistent = dict(completed, _id=ObjectId(), file_id=None,
                        original_cleanup_status=None, original_deleted_at=None)
    valid_validator.db["processed_pdfs"].rows = [inconsistent]
    report = await valid_validator.validate()
    assert report["anomaly_counts"]["completed.original_absent_without_evidence"] == 1
    assert report["eligible_for_approval"] is False


@pytest.mark.asyncio
async def test_failed_with_original_is_valid_and_recorded_missing_original_is_allowed(valid_validator):
    from datetime import datetime, timezone
    doc_id, file_id, content = _put_valid_pending(valid_validator)
    doc = valid_validator.db["processed_pdfs"].rows[0]
    doc.update(status="failed", failed_at=datetime.now(timezone.utc),
               last_error="attempts_exhausted", error_message="failed",
               processing_cycle_id="cycle", processing_cycle_started_at=datetime.now(timezone.utc),
               attempt_count=5)
    report = await valid_validator.validate()
    assert report["eligible_for_approval"] is True
    missing = dict(doc, _id=ObjectId(), file_id=None, last_error="pdf_original_missing")
    valid_validator.db["processed_pdfs"].rows = [missing]
    valid_validator.db["fs.files"].rows = []
    valid_validator.db["fs.chunks"].rows = []
    report = await valid_validator.validate()
    assert report["legitimate_pending_counts"]["failed.original_missing_recorded"] == 1
    assert report["eligible_for_approval"] is True


@pytest.mark.asyncio
async def test_multiple_document_references_and_cleanup_pending_are_classified(valid_validator):
    from datetime import datetime, timezone
    first_id, fid, content = _put_valid_pending(valid_validator)
    first = valid_validator.db["processed_pdfs"].rows[0]
    second = dict(first, _id=ObjectId(), filename="other.pdf")
    valid_validator.db["processed_pdfs"].rows.append(second)
    report = await valid_validator.validate()
    assert report["anomaly_counts"]["gridfs.multiple_document_references"] >= 1

    valid_validator.db["processed_pdfs"].rows = [first]
    first.update(status="completed", content_type="string", content="done",
                 page_count=1, completed_at=datetime.now(timezone.utc),
                 original_cleanup_status="pending")
    valid_validator.db["fs.files"].rows[0]["filename"] = first["filename"]
    report = await valid_validator.validate()
    assert report["legitimate_pending_counts"]["completed.cleanup_pending"] == 1
    assert report["eligible_for_approval"] is True

@pytest.mark.asyncio
async def test_revalidation_detects_relevant_document_change(valid_validator):
    from datetime import datetime, timedelta, timezone
    _put_valid_pending(valid_validator)
    report = await valid_validator.validate()
    valid_validator.db["processed_pdfs"].rows[0]["updated_at"] += timedelta(seconds=1)
    confirmation = (
        f"APPROVE {report['instance_id']}/{report['database']} "
        f"{report['backup_sha256']} {report['validation_id']}"
    )
    from src.maintenance.restore_validation import RestoreValidationError
    with pytest.raises(RestoreValidationError):
        await valid_validator.approve(report["validation_id"], confirmation=confirmation)


@pytest.mark.asyncio
async def test_upload_lease_type_is_projected_and_validated(valid_validator):
    from datetime import datetime, timezone
    checksum = hashlib.sha256(b"x").hexdigest()
    valid_validator.db["processed_pdfs"].rows = [{
        "_id": ObjectId(), "filename": "upload.pdf", "status": "uploading",
        "checksum": checksum, "size_bytes": 1, "created_at": datetime.now(timezone.utc),
        "updated_at": datetime.now(timezone.utc), "upload_lease_until": "not-a-date",
        "upload_owner_id": "owner", "upload_fencing_token": "fence",
    }]
    report = await valid_validator.validate()
    assert report["anomaly_counts"]["document.invalid_date"] == 1
    assert any(detail.get("field") == "upload_lease_until" for detail in report["details"])


@pytest.mark.asyncio
async def test_completed_reference_missing_without_cleanup_evidence_is_blocked(valid_validator):
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)
    valid_validator.db["processed_pdfs"].rows = [{
        "_id": ObjectId(), "filename": "completed.pdf", "status": "completed",
        "checksum": hashlib.sha256(b"x").hexdigest(), "size_bytes": 1,
        "file_id": ObjectId(), "created_at": now, "updated_at": now,
        "completed_at": now, "content": "result", "page_count": 1,
    }]
    report = await valid_validator.validate()
    assert report["anomaly_counts"]["gridfs.file_missing"] == 1
    assert report["eligible_for_approval"] is False


@pytest.mark.asyncio
async def test_processing_expired_lease_with_valid_original_is_recoverable(valid_validator):
    from datetime import datetime, timedelta, timezone
    _, file_id, _ = _put_valid_pending(valid_validator)
    doc = valid_validator.db["processed_pdfs"].rows[0]
    now = datetime.now(timezone.utc)
    owner, upload_fence = "upload-owner", "upload-fence"
    doc.update(
        status="processing", worker_id="worker", fencing_token="worker-fence",
        processing_cycle_id="cycle", processing_cycle_started_at=now,
        lease_until=now - timedelta(minutes=1), heartbeat_at=now,
        upload_owner_id=owner, upload_fencing_token=upload_fence,
    )
    valid_validator.db["fs.files"].rows[0]["metadata"].update(
        upload_owner_id=owner, upload_fencing_token=upload_fence,
    )
    report = await valid_validator.validate()
    assert report["legitimate_pending_counts"]["processing.expired_lease_recoverable"] == 1
    assert report["eligible_for_approval"] is True
    assert report["processing_enabled"] is False
