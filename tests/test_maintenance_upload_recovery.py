"""Integrity checks for uploads that cannot yet be associated online."""

import hashlib
import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from bson import ObjectId

from src.maintenance.upload_scanner import (
    CandidateClassification,
    UploadCandidateScanner,
)
from src.repository.gridfs_repository import GridFSRepository


class Cursor:
    def __init__(self, docs):
        self.docs = docs

    def sort(self, _keys):
        self.docs.sort(key=lambda row: row["_id"])
        return self

    def limit(self, amount):
        self.docs = self.docs[:amount]
        return self

    async def to_list(self, length):
        return self.docs[:length]


class ReadOnlyDocuments:
    def __init__(self, doc):
        self.doc = doc
        self.writes = 0

    def find(self, _query, _projection):
        return Cursor([self.doc])

    async def update_one(self, *_args, **_kwargs):
        self.writes += 1
        raise AssertionError("scanner must not mutate document ownership")

    async def find_one_and_update(self, *_args, **_kwargs):
        self.writes += 1
        raise AssertionError("scanner must not acquire ownership")


class ReadOnlyGridFS:
    def __init__(self, record):
        self.record = record
        self.read_calls = 0
        self.chunk_reads = 0
        self.max_block_size = 0
        self.stream_closed = False
        self.writes = 0

    async def find_upload_files(self, document_id, *, limit):
        assert document_id == str(self.record["metadata"]["document_id"])
        assert limit == 2
        return [self.record]

    async def read(self, _file_id):
        self.read_calls += 1
        if isinstance(self.record["content"], Exception):
            raise self.record["content"]
        return self.record["content"]

    async def iter_read_chunks(self, _file_id, *, block_size):
        self.max_block_size = max(self.max_block_size, block_size)
        content = self.record["content"]
        try:
            if isinstance(content, Exception):
                raise content
            for offset in range(0, len(content), block_size):
                self.chunk_reads += 1
                yield content[offset : offset + block_size]
        finally:
            self.stream_closed = True


def _fixtures(*, content=b"verified pdf bytes", metadata=None, length=None):
    now = datetime.now(timezone.utc)
    doc_id = ObjectId()
    checksum = hashlib.sha256(b"verified pdf bytes").hexdigest()
    document = {
        "_id": doc_id,
        "status": "uploading",
        "checksum": checksum,
        "size_bytes": len(b"verified pdf bytes"),
        "upload_owner_id": "old-owner",
        "upload_fencing_token": "old-fence",
        "upload_lease_until": now - timedelta(minutes=1),
        "file_id": None,
    }
    file_id = ObjectId()
    info = {
        "_id": file_id,
        "length": len(b"verified pdf bytes") if length is None else length,
        "metadata": metadata
        or {
            "document_id": str(doc_id),
            "checksum": checksum,
            "upload_owner_id": "old-owner",
            "upload_fencing_token": "old-fence",
        },
        "content": content,
    }
    return now, document, info


@pytest.mark.asyncio
async def test_intact_matching_file_is_verified_but_deferred_offline():
    now, document, record = _fixtures()
    documents = ReadOnlyDocuments(document)
    gridfs = ReadOnlyGridFS(record)
    scanner = UploadCandidateScanner(documents, gridfs, batch_size=1)

    results = await scanner.scan_batch(now=now)

    assert results[0].classification is CandidateClassification.DEFERRED_OFFLINE
    assert "writer_quiescence_unproven" in results[0].reason
    assert gridfs.read_calls == 0
    assert gridfs.chunk_reads > 0
    assert gridfs.max_block_size <= 64 * 1024
    assert gridfs.stream_closed
    assert documents.writes == gridfs.writes == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("content", "length", "metadata"),
    [
        (b"corrupt bytes", None, None),
        (b"verified pdf bytes", 1, None),
        (
            b"verified pdf bytes",
            None,
            {"document_id": "different", "checksum": "bad"},
        ),
        (RuntimeError("missing GridFS chunk"), None, None),
    ],
)
async def test_unverified_or_partial_file_is_ambiguous(
    content, length, metadata
):
    now, document, record = _fixtures(
        content=content,
        length=length,
        metadata=metadata,
    )
    gridfs = ReadOnlyGridFS(record)
    scanner = UploadCandidateScanner(
        ReadOnlyDocuments(document),
        gridfs,
        batch_size=1,
    )

    result = (await scanner.scan_batch(now=now))[0]

    assert result.classification is CandidateClassification.AMBIGUOUS
    assert gridfs.read_calls == 0
    if metadata is None and length is None:
        assert gridfs.stream_closed


@pytest.mark.asyncio
async def test_receive_size_limit_rejects_before_streaming():
    now, document, record = _fixtures()
    max_bytes = len(record["content"]) - 1
    gridfs = ReadOnlyGridFS(record)
    scanner = UploadCandidateScanner(
        ReadOnlyDocuments(document),
        gridfs,
        batch_size=1,
        max_upload_bytes=max_bytes,
    )

    result = (await scanner.scan_batch(now=now))[0]

    assert result.classification is CandidateClassification.AMBIGUOUS
    assert "exceeds_receive_limit" in result.reason
    assert gridfs.chunk_reads == 0


@pytest.mark.asyncio
async def test_streamed_bytes_over_expected_size_are_rejected_and_stream_closed():
    now, document, record = _fixtures()
    record["content"] = b"verified pdf bytesextra"
    gridfs = ReadOnlyGridFS(record)
    scanner = UploadCandidateScanner(
        ReadOnlyDocuments(document),
        gridfs,
        batch_size=1,
    )

    result = (await scanner.scan_batch(now=now))[0]

    assert result.classification is CandidateClassification.AMBIGUOUS
    assert "size_mismatch" in result.reason
    assert gridfs.stream_closed


@pytest.mark.asyncio
async def test_cancelled_incremental_verification_closes_gridfs_stream():
    now, document, record = _fixtures()
    entered_read = asyncio.Event()
    keep_waiting = asyncio.Event()
    gridfs = ReadOnlyGridFS(record)

    async def blocked_chunks(_file_id, *, block_size):
        try:
            yield b"first block"
            entered_read.set()
            await keep_waiting.wait()
        finally:
            gridfs.stream_closed = True

    gridfs.iter_read_chunks = blocked_chunks
    scanner = UploadCandidateScanner(
        ReadOnlyDocuments(document),
        gridfs,
        batch_size=1,
    )
    task = asyncio.create_task(scanner.scan_batch(now=now))
    await asyncio.wait_for(entered_read.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert gridfs.stream_closed


@pytest.mark.asyncio
async def test_timed_out_incremental_verification_closes_gridfs_stream():
    now, document, record = _fixtures()
    entered_read = asyncio.Event()
    gridfs = ReadOnlyGridFS(record)

    async def slow_chunks(_file_id, *, block_size):
        try:
            yield b"first block"
            entered_read.set()
            await asyncio.Event().wait()
        finally:
            gridfs.stream_closed = True

    gridfs.iter_read_chunks = slow_chunks
    scanner = UploadCandidateScanner(
        ReadOnlyDocuments(document),
        gridfs,
        batch_size=1,
    )

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(scanner.scan_batch(now=now), timeout=0.01)

    assert entered_read.is_set()
    assert gridfs.stream_closed


class FakeDownloadStream:
    def __init__(self, blocks, *, failure=None, block_event=None):
        self.blocks = iter(blocks)
        self.failure = failure
        self.block_event = block_event
        self.read_sizes = []
        self.closed = False

    async def read(self, size):
        self.read_sizes.append(size)
        if self.block_event is not None and len(self.read_sizes) > 1:
            await self.block_event.wait()
        if self.failure is not None:
            raise self.failure
        return next(self.blocks, b"")

    def close(self):
        self.closed = True


class FakeBucket:
    def __init__(self, stream):
        self.stream = stream

    async def open_download_stream(self, _file_id):
        return self.stream


@pytest.mark.asyncio
async def test_repository_streams_bounded_blocks_and_closes_on_success():
    stream = FakeDownloadStream([b"one", b"two"])
    repository = GridFSRepository(object())
    repository._bucket = lambda: FakeBucket(stream)

    blocks = [
        block
        async for block in repository.iter_read_chunks(
            ObjectId(),
            block_size=3,
        )
    ]

    assert blocks == [b"one", b"two"]
    assert stream.read_sizes == [3, 3, 3]
    assert stream.closed


@pytest.mark.asyncio
async def test_repository_stream_closes_after_read_error():
    stream = FakeDownloadStream([], failure=RuntimeError("incomplete chunk"))
    repository = GridFSRepository(object())
    repository._bucket = lambda: FakeBucket(stream)

    with pytest.raises(RuntimeError, match="incomplete chunk"):
        async for _block in repository.iter_read_chunks(ObjectId(), block_size=4):
            pass

    assert stream.closed


@pytest.mark.asyncio
async def test_repository_stream_closes_on_consumer_cancellation():
    keep_reading = asyncio.Event()
    stream = FakeDownloadStream(
        [b"first"],
        block_event=keep_reading,
    )
    repository = GridFSRepository(object())
    repository._bucket = lambda: FakeBucket(stream)
    first_block = asyncio.Event()

    async def consume():
        async for _block in repository.iter_read_chunks(
            ObjectId(),
            block_size=5,
        ):
            first_block.set()

    task = asyncio.create_task(consume())
    await asyncio.wait_for(first_block.wait(), timeout=1)
    # Ensure the consumer is suspended in the next GridFS read.
    while len(stream.read_sizes) < 2:
        await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert stream.closed
