from src.config.config import settings
from src.repository.document_repository import DocumentRepository
from src.repository.processing_repository import ProcessingRepository


class FakeDatabase:
    def __init__(self):
        self.collections = {}

    def __getitem__(self, name):
        return self.collections.setdefault(name, object())


def test_repositories_keep_global_collection_as_default():
    db = FakeDatabase()

    documents = DocumentRepository(db)
    processing = ProcessingRepository(db)

    assert documents.collection._collection is db[settings.mongo_collection]
    assert processing.collection is db[settings.mongo_collection]


def test_repositories_accept_explicit_collection_without_changing_settings():
    db = FakeDatabase()
    previous_collection = settings.mongo_collection

    documents = DocumentRepository(db, collection_name="offline_documents")
    processing = ProcessingRepository(db, collection_name="offline_documents")

    assert documents.collection._collection is db["offline_documents"]
    assert processing.collection is db["offline_documents"]
    assert settings.mongo_collection == previous_collection


def test_repositories_reject_invalid_explicit_collection_names():
    db = FakeDatabase()

    for repository in (DocumentRepository, ProcessingRepository):
        try:
            repository(db, collection_name=" ")
        except ValueError as error:
            assert "collection_name" in str(error)
        else:
            raise AssertionError("empty collection name was accepted")
