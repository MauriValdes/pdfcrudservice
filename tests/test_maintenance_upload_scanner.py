"""Report-only candidate selection and classification tests."""

import asyncio
import hashlib
import logging
from datetime import datetime, timedelta, timezone

import pytest
from bson import ObjectId

from src.maintenance.upload_scanner import (
    CandidateClassification,
    UploadCandidateScanner,
)


def candidate(**overrides):
    now = datetime.now(timezone.utc)
    data = {
        "_id": ObjectId(),
        "status": "uploading",
        "checksum": hashlib.sha256(ObjectId().binary).hexdigest(),
        "size_bytes": 17,
        "upload_owner_id": "owner-secret",
        "upload_fencing_token": "fence-secret",
        "upload_lease_until": now + timedelta(minutes=1),
        "file_id": None,
    }
    return data | overrides


class Cursor:
    def __init__(self, docs):
        self.docs = docs
        self.sort_args = None
        self.limit_count = None

    def sort(self, args):
        self.sort_args = args
        self.docs.sort(key=lambda d: d["_id"])
        return self

    def limit(self, count):
        self.limit_count = count
        self.docs = self.docs[:count]
        return self

    async def to_list(self, length):
        return self.docs[:length]


class Collection:
    def __init__(self, pages):
        self.pages = list(pages)
        self.queries = []
        self.cursor = None
        self.cursors = []
        self.mutations = 0

    def find(self, query, projection=None):
        self.queries.append((query, projection))
        page = list(self.pages.pop(0) if self.pages else [])
        after_literal = query.get("$expr", {}).get("$gt", [None, {}])[1]
        after_id = after_literal.get("$literal")
        if after_id is not None:
            page = [document for document in page if document["_id"] > after_id]
        self.cursor = Cursor(page)
        self.cursors.append(self.cursor)
        return self.cursor

    def __getattr__(self, name):
        if name in {"update_one", "delete_one", "find_one_and_update", "insert_one"}:
            async def mutation(*args, **kwargs):
                self.mutations += 1
                raise AssertionError("scanner must be report-only")
            return mutation
        raise AttributeError(name)


class GridFS:
    def __init__(self, records=None):
        self.records = records or {}
        self.stat_calls = []

    async def stat(self, file_id):
        self.stat_calls.append(file_id)
        return self.records.get(file_id)

    async def find_upload_files(self, document_id, *, limit):
        return []


@pytest.mark.asyncio
async def test_classifies_active_abandoned_and_inconsistent_without_mutations(caplog):
    caplog.set_level(logging.INFO, logger="src.maintenance.upload_scanner")
    active = candidate()
    abandoned = candidate(
        upload_lease_until=datetime.now(timezone.utc) - timedelta(seconds=1)
    )
    inconsistent = candidate(upload_owner_id=None)
    collection = Collection([[active, abandoned, inconsistent]])
    scanner = UploadCandidateScanner(collection, GridFS(), batch_size=10)

    result = await scanner.scan_batch(now=datetime.now(timezone.utc))

    assert [entry.classification for entry in result] == [
        CandidateClassification.ACTIVE,
        CandidateClassification.DEFERRED_OFFLINE,
        CandidateClassification.AMBIGUOUS,
    ]
    assert collection.mutations == 0
    assert "owner-secret" not in caplog.text
    assert "fence-secret" not in caplog.text
    assert "a" * 64 not in caplog.text


@pytest.mark.asyncio
async def test_batch_is_bounded_deterministic_and_pages_fairly():
    docs = [candidate() for _ in range(4)]
    collection = Collection([docs, docs])
    scanner = UploadCandidateScanner(collection, GridFS(), batch_size=2)

    first = await scanner.scan_batch()
    second = await scanner.scan_batch()

    assert len(first) == len(second) == 2
    assert len({row.document_ref for row in first + second}) == 4
    assert collection.queries[0][0] == {"status": "uploading"}
    assert collection.queries[1][0]["$expr"]["$gt"] == [
        "$_id",
        {"$literal": docs[1]["_id"]},
    ]
    assert all(len(row.document_ref) == 16 for row in first + second)
    assert {row.document_ref for row in first}.isdisjoint(
        row.document_ref for row in second
    )
    assert [cursor.limit_count for cursor in collection.cursors] == [2, 2]


@pytest.mark.asyncio
async def test_gridfs_identity_mismatch_and_malformed_lease_are_ambiguous():
    file_id = ObjectId()
    doc = candidate(file_id=file_id)
    gridfs = GridFS({file_id: type("Info", (), {
        "metadata": {
            "document_id": str(ObjectId()),
            "upload_owner_id": "owner-secret",
            "upload_fencing_token": "fence-secret",
        },
        "length": 17,
    })()})
    scanner = UploadCandidateScanner(
        Collection([[doc, candidate(upload_lease_until="soon")]]),
        gridfs,
        batch_size=10,
    )

    result = await scanner.scan_batch()
    assert [entry.classification for entry in result] == [
        CandidateClassification.AMBIGUOUS,
        CandidateClassification.AMBIGUOUS,
    ]
    assert len(gridfs.stat_calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("checksum", "size_bytes"),
    [
        ("z" * 64, 17),
        ("a" * 48, 17),
        ("A" * 64, 17),
        (hashlib.sha256(b"valid").hexdigest(), 0),
        (hashlib.sha256(b"valid").hexdigest(), -1),
        (hashlib.sha256(b"valid").hexdigest(), True),
    ],
)
async def test_invalid_checksum_or_size_is_classified_ambiguous(checksum, size_bytes):
    scanner = UploadCandidateScanner(
        Collection([[candidate(checksum=checksum, size_bytes=size_bytes)]]),
        GridFS(),
        batch_size=1,
    )

    result = await scanner.scan_batch()

    assert result[0].classification is CandidateClassification.AMBIGUOUS
    assert result[0].reason == "invalid_document_identity"


@pytest.mark.asyncio
async def test_timeout_and_shutdown_are_respected_by_scan_loop():
    gate = asyncio.Event()

    class SlowCollection(Collection):
        def find(self, query, projection=None):
            class SlowCursor(Cursor):
                async def to_list(self, length):
                    await gate.wait()
            self.cursor = SlowCursor([])
            return self.cursor

    scanner = UploadCandidateScanner(SlowCollection([]), GridFS(), batch_size=1)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(scanner.scan_batch(), timeout=0.01)
    gate.set()
