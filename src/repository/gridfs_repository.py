"""Adaptador de acceso a GridFS para almacenar los PDF originales."""
import asyncio
import inspect
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Awaitable, Callable, Mapping, Optional

from bson import ObjectId
from gridfs.errors import NoFile
from motor.motor_asyncio import AsyncIOMotorGridFSBucket

logger = logging.getLogger(__name__)


class GridFSUploadInterruptedError(Exception):
    """La señal del caller indica que no se debe continuar la carga."""


async def _await_operation(
    operation: Awaitable[Any],
) -> tuple[Any, asyncio.CancelledError | None, bool]:
    """Espera una operación Motor sin propagarle la cancelación del caller.

    Retorna (resultado, cancelación externa, éxito confirmado). Si el future
    se cancela o falla mientras se drena una cancelación externa, el tercer
    valor es False y el resultado remoto se considera incierto.
    """
    future = asyncio.ensure_future(operation)
    try:
        return await asyncio.shield(future), None, True
    except asyncio.CancelledError as cancellation:
        if future.cancelled():
            return None, cancellation, False

        while not future.done():
            try:
                await asyncio.shield(future)
            except asyncio.CancelledError:
                if future.cancelled():
                    return None, cancellation, False
                # Otra cancelación del caller: seguir drenando el mismo future.
                continue
            except BaseException:
                # Recuperar el error al consultar future.result() abajo.
                break

        if future.cancelled():
            return None, cancellation, False
        try:
            return future.result(), cancellation, True
        except BaseException:
            # Consumir el resultado incierto; la cancelación original prevalece.
            return None, cancellation, False


@dataclass(frozen=True)
class GridFSFileInfo:
    """Metadatos de un archivo almacenado en GridFS."""

    file_id: ObjectId
    filename: str
    length: int
    metadata: Optional[Mapping[str, Any]]
    upload_date: Optional[datetime]
    content_type: Optional[str]


class GridFSRepository:
    """Repositorio de archivos PDF almacenados en GridFS."""

    def __init__(self, db):
        self.db = db

    def _bucket(self) -> AsyncIOMotorGridFSBucket:
        """Crea un bucket GridFS sobre la base Motor existente."""
        return AsyncIOMotorGridFSBucket(self.db)

    async def save(
        self,
        file_id: ObjectId,
        filename: str,
        data: bytes,
        metadata: Optional[Mapping[str, Any]] = None,
        *,
        should_continue: Callable[[], bool] | None = None,
    ) -> ObjectId:
        """Guarda un archivo con un identificador preasignado.

        El file_id debe ser un ObjectId nuevo y único para cada intento de
        carga. No se realizan consultas previas para comprobar su disponibilidad.

        Escribe en bloques GridFS y consulta opcionalmente la señal cooperativa
        antes de abrir, escribir y cerrar. Un cierre fallido o cancelado se
        conserva como resultado incierto y nunca se aborta automáticamente.
        """
        def check_can_continue() -> None:
            if should_continue is not None and not should_continue():
                raise GridFSUploadInterruptedError(
                    "La carga GridFS fue interrumpida por el caller."
                )

        async def abort_safely() -> None:
            try:
                _, abort_cancellation, abort_succeeded = await _await_operation(
                    grid_in.abort()
                )
                if abort_cancellation is not None and not abort_succeeded:
                    logger.error(
                        "No se pudo confirmar el abort GridFS para file_id=%s",
                        file_id,
                    )
            except BaseException:
                logger.exception(
                    "No se pudo abortar la carga GridFS para file_id=%s",
                    file_id,
                )

        check_can_continue()
        bucket = self._bucket()
        grid_in = bucket.open_upload_stream_with_id(
            file_id,
            filename,
            metadata=metadata,
        )

        chunk_size = grid_in.chunk_size
        for offset in range(0, len(data), chunk_size):
            try:
                check_can_continue()
            except BaseException:
                await abort_safely()
                raise

            block = data[offset : offset + chunk_size]
            # Los errores genéricos de write tienen resultado remoto incierto.
            _, cancellation, write_succeeded = await _await_operation(
                grid_in.write(block)
            )

            if cancellation is not None:
                if write_succeeded:
                    await abort_safely()
                raise cancellation

        try:
            check_can_continue()
        except BaseException:
            await abort_safely()
            raise

        # close() puede haber persistido el archivo antes de un error.
        _, cancellation, close_succeeded = await _await_operation(
            grid_in.close()
        )

        if cancellation is not None:
            # Un cierre iniciado nunca se aborta, aunque termine correctamente.
            raise cancellation
        if not close_succeeded:
            # El future fue cancelado independientemente: resultado incierto.
            raise asyncio.CancelledError()

        # Una interrupción durante close informa al caller, pero no borra el
        # archivo completo que close() pudo confirmar.
        check_can_continue()
        return file_id

    async def stat(self, file_id: ObjectId) -> Optional[GridFSFileInfo]:
        """Devuelve los metadatos del archivo o ``None`` si no existe."""
        bucket = self._bucket()

        try:
            grid_out = await bucket.open_download_stream(file_id)
        except NoFile:
            return None

        return GridFSFileInfo(
            file_id=file_id,
            filename=grid_out.filename,
            length=grid_out.length,
            metadata=grid_out.metadata,
            upload_date=grid_out.upload_date,
            content_type=grid_out.content_type,
        )

    async def find_upload_files(
        self,
        document_id: str,
        *,
        limit: int = 2,
    ) -> list[dict[str, Any]]:
        """Find a bounded set of GridFS files explicitly tied to one upload.

        The two-result cap lets callers distinguish a unique association from
        duplicate/ambiguous metadata without scanning or matching by checksum.
        """
        if not isinstance(document_id, str) or not document_id:
            raise ValueError("document_id must be a non-empty string")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError("limit must be a positive integer")

        cursor = (
            self.db["fs.files"]
            .find(
                {"metadata.document_id": document_id},
                {
                    "_id": 1,
                    "length": 1,
                    "metadata": 1,
                    "filename": 1,
                    "uploadDate": 1,
                },
            )
            .sort([("_id", 1)])
            .limit(limit)
        )
        return await cursor.to_list(length=limit)

    async def read(self, file_id: ObjectId) -> bytes:
        """Devuelve el contenido completo del archivo.

        Si el archivo no existe, propaga ``gridfs.errors.NoFile``.
        """
        bucket = self._bucket()
        grid_out = await bucket.open_download_stream(file_id)
        return await grid_out.read()

    async def iter_read_chunks(
        self,
        file_id: ObjectId,
        *,
        block_size: int = 64 * 1024,
    ):
        """Yield bounded download blocks and always close the GridFS stream.

        This additive streaming API leaves :meth:`read` unchanged for existing
        callers. GridFS close is local/resource cleanup; it never deletes data.
        """
        if not isinstance(file_id, ObjectId):
            raise ValueError("file_id must be an ObjectId")
        if isinstance(block_size, bool) or not isinstance(block_size, int) or block_size <= 0:
            raise ValueError("block_size must be a positive integer")

        grid_out = await self._bucket().open_download_stream(file_id)
        try:
            while True:
                block = await grid_out.read(block_size)
                if not block:
                    break
                yield block
        finally:
            close_result = grid_out.close()
            if inspect.isawaitable(close_result):
                close_task = asyncio.ensure_future(close_result)
                try:
                    await asyncio.shield(close_task)
                except asyncio.CancelledError:
                    try:
                        await asyncio.shield(close_task)
                    finally:
                        raise

    async def delete(self, file_id: ObjectId) -> bool:
        """Elimina el archivo y sus chunks.

        Devuelve ``True`` si existía y fue eliminado, ``False`` si no existía.
        """
        bucket = self._bucket()

        try:
            await bucket.delete(file_id)
        except NoFile:
            return False

        return True
