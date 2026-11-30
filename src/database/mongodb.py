import asyncio
import logging

from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import (
    AutoReconnect,
    ConnectionFailure,
    NetworkTimeout,
    PyMongoError,
    ServerSelectionTimeoutError,
)

from src.core.exceptions import DatabaseUnavailableError
from src.config.config import MONGO_TEST_DATABASE, settings
from src.database.indexes import ensure_required_indexes

logger = logging.getLogger(__name__)

# Intervalo de supervisión en segundos (configurable)
SUPERVISION_INTERVAL = 30
_RETRY_MAX_SECONDS = 30
_RETRY_BASE_DELAYS = (1, 2, 4, 8, 16)
_RECOVERABLE_MONGO_ERRORS = (
    AutoReconnect,
    ConnectionFailure,
    NetworkTimeout,
    ServerSelectionTimeoutError,
)


def is_recoverable_mongo_error(error: BaseException) -> bool:
    """Return True only for recognized MongoDB availability failures."""
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, DatabaseUnavailableError):
            return True
        if isinstance(current, _RECOVERABLE_MONGO_ERRORS):
            return True
        if isinstance(current, PyMongoError) and current.timeout is True:
            return True
        if getattr(current, "_mongo_recoverable", False):
            return True
        current = current.__cause__
    return False


class MongoDB:
    """Gestiona la conexión a MongoDB con reintentos y recuperación automática.

    Sigue el principio 4 de Twelve-Factor App: los backing services se tratan
    como recursos adjuntos. La aplicación puede iniciar aunque MongoDB no esté
    disponible y se recupera automáticamente cuando vuelve.

    Características:
    - Conexión perezosa: FastAPI inicia aunque MongoDB esté caído.
    - Reintentos indefinidos con backoff exponencial.
    - Supervisión continua mediante ping para detectar desconexiones.
    - Recuperación automática cuando MongoDB vuelve a estar disponible.
    - Índices creados idempotentemente; reintentados tras recuperación.
    """

    def __init__(self):
        self._mongo_url = None
        self._database_name = None
        self._testing = False
        self.client = None
        self.db = None
        self._connected = False
        # Flag para hacer seguimiento si los índices obligatorios se crearon exitosamente
        self._indexes_created = False
        # Contador de reintentos para backoff exponencial (único, gestionado por retry_connect)
        self._retry_attempt = 0
        self._last_connect_failure_recoverable = False
        self._reconnect_requested = False
        self._retry_stop_event: asyncio.Event | None = None
        self._supervision_error: BaseException | None = None
        # Bandera para indicar si el supervisor debe terminar por caída detectada
        self._supervision_shutdown = False
        # Tarea de supervisión en background (creada por start_supervision)
        self._supervision_task = None

    @classmethod
    def for_testing(cls):
        """Create an isolated manager using only the validated test URI/database."""
        manager = cls()
        manager._mongo_url = settings.get_mongo_test_url()
        manager._database_name = MONGO_TEST_DATABASE
        manager._testing = True
        return manager

    @property
    def connected(self) -> bool:
        """Indica si la conexión actual está activa."""
        return self._connected

    @property
    def indexes_ready(self) -> bool:
        """Indica si los índices obligatorios están inicializados sobre la conexión actual.

        Returns True solo si hay una conexión activa y los índices obligatorios
        (checksum, trabajos pendientes y leases vencidos) se inicializaron.

        Esta propiedad es síncrona para evitar coroutines sin await en contexto
        de tests y endpoints síncronos.
        """
        if not self._connected or self.db is None:
            return False
        return self._indexes_created

    async def _cleanup_connection(self):
        """Cierra el cliente actual y deja la conexión en estado no disponible."""
        self._connected = False
        self._indexes_created = False
        client = self.client
        self.client = None
        self.db = None
        if client is not None:
            try:
                close_result = client.close()
                if asyncio.iscoroutine(close_result):
                    await close_result
            except Exception:
                logger.warning("Error al cerrar cliente MongoDB durante la limpieza")

    async def connect(self, database_name: str = None):
        """Intenta conectar a MongoDB y dejar los índices obligatorios listos.

        Este método puede lanzarse varias veces desde retry_connect().
        Si el ping o la creación del índice fallan, limpia el estado y los
        recursos y PROPAGA la excepción: la conexión sólo se considera
        exitosa cuando ping e índices terminaron correctamente.

        Args:
            database_name: Nombre de la base de datos. Si no se provee, usa
                la configuración por defecto.

        Raises:
            Exception: si el ping o la inicialización de cualquiera de los
                índices requeridos falla.
        """
        if self._testing and database_name not in (None, MONGO_TEST_DATABASE):
            raise ValueError(
                f"La conexión de testing solo permite la base {MONGO_TEST_DATABASE}."
            )

        self._last_connect_failure_recoverable = False
        # Una conexión nueva debe volver a demostrar la disponibilidad del
        # conjunto completo de índices antes de publicar readiness.
        self._connected = False
        self._indexes_created = False

        # Crear cliente MongoDB (único, no acumular instancias)
        if self.client is not None:
            await self._cleanup_connection()
            logger.info("Referencias del cliente anterior limpiadas antes de reconectar")

        mongo_url = self._mongo_url if self._testing else settings.mongo_url
        selected_database = (
            self._database_name
            if self._testing
            else database_name or settings.mongo_db_dev
        )
        try:
            self.client = AsyncIOMotorClient(
                mongo_url,
                w=1,
                journal=True,
            )
        except Exception:
            if self._testing:
                raise RuntimeError(
                    "No se pudo inicializar el cliente MongoDB de testing; "
                    "verifique MONGO_TEST_URL."
                ) from None
            raise

        # Selección dinámica de la base de datos
        self.db = self.client[selected_database]

        # Verificar conexión con ping; si falla, limpiar y propagar
        try:
            await self.client.admin.command('ping')
            logger.info("Ping a MongoDB exitoso")
        except asyncio.CancelledError:
            await self._cleanup_connection()
            raise
        except Exception as e:
            if self._testing:
                logger.warning("Ping a MongoDB de testing falló; conexión no establecida.")
            else:
                logger.warning(f"Ping a MongoDB falló: {e}. No se establece conexión.")
            await self._cleanup_connection()
            logger.error("No se pudo establecer conexión con MongoDB - ping falló")
            if self._testing:
                self._last_connect_failure_recoverable = (
                    is_recoverable_mongo_error(e)
                )
                raise RuntimeError(
                    "Falló el ping a MongoDB de testing; revise conectividad y credenciales."
                ) from None
            raise

        # Ping exitoso: recién ahora la conexión está establecida
        self._connected = True
        logger.info(f"Conectado a MongoDB en la base de datos: {self.db.name}")

        # Garantizar el conjunto completo de índices requeridos. La conexión
        # no se considera lista hasta que termine exitosamente la operación.
        try:
            collection = self.db[settings.mongo_collection]
            await ensure_required_indexes(collection)
            self._indexes_created = True
            logger.info("Índices requeridos creados o ya existentes.")
        except asyncio.CancelledError:
            await self._cleanup_connection()
            raise
        except Exception as e:
            logger.error(
                f"Fallo la inicialización de índices: "
                + (
                    "la conexión de testing no se considera completa."
                    if self._testing
                    else f"la conexión no se considera completa: {e}"
                )
            )
            await self._cleanup_connection()
            if self._testing:
                self._last_connect_failure_recoverable = (
                    is_recoverable_mongo_error(e)
                )
                raise RuntimeError(
                    "Falló la inicialización de índices en MongoDB de testing."
                ) from None
            self._last_connect_failure_recoverable = (
                is_recoverable_mongo_error(e)
            )
            raise

        # Recuperación completa (ping + índices): recién aquí se reinicia el
        # contador de reintentos que gestiona retry_connect.
        self._retry_attempt = 0
        self._last_connect_failure_recoverable = False
        self._supervision_error = None

    async def disconnect(self):
        """Cierra la conexión con MongoDB de forma gracefull."""
        if self.client:
            self.client.close()
            logger.info("Conexión con MongoDB cerrada")
        self._connected = False
        self.client = None
        self.db = None
        self._indexes_created = False

    # Método alias por compatibilidad con código existente que usa .close()
    async def close(self):
        await self.disconnect()

    # -----------------------------------------------------------------
    # Supervisión continua de la conexión
    # -----------------------------------------------------------------

    async def _supervise_loop(self):
        """Bucle de supervisión continua.

        Se ejecuta en background después de conectarse exitosamente.
        Esta es la única tarea de supervisión. Su trabajo es:
        - Cada SUPERVISION_INTERVAL segundos hacer ping a MongoDB.
        - Si el ping falla, marcar _connected = False y _indexes_created = False,
          y FINALIZAR su ciclo sin intentar reconectar.
        - Si el ping tiene éxito, actualizar _connected = True.
        - Propagar correctamente las cancelaciones para apagado graceful.
        - NUNCA crea ni cierra clientes MongoDB.
        - NUNCA intenta reconectar - eso lo hace retry_connect exclusivamentE.

        La finalización del supervisor permite que retry_connect() detecte la
        caída y asuma la reconexión con backoff correspondiente.
        """
        logger.info("Iniciando bucle de supervisión continua de MongoDB")
        # Primera verificación: esperar un poco para que el sistema estabilice
        await asyncio.sleep(5)

        while True:
            try:
                # Ping cada SUPERVISION_INTERVAL segundos
                await asyncio.sleep(SUPERVISION_INTERVAL)
                # Verificar si alguien solicitó apagado antes de hacer ping
                if self._supervision_shutdown:
                    logger.info("Supervisión cancelada: se solicitó apagado antes de ping")
                    self._connected = False
                    self._indexes_created = False
                    # NO se descarta el cliente: disconnect() es responsable
                    # del cierre efectivo de los recursos.
                    return
                await self.client.admin.command('ping')
                # Si llegamos aquí, el ping fue exitoso
                if not self._connected:
                    logger.info("MongoDB recuperado después de una caída previa")
                self._connected = True
                # El supervisor se limita al ping periódico y a la detección
                # de caída de MongoDB.
                # La creación/verificación de índices es responsabilidad
                # exclusiva de connect(), que la ejecuta antes de considerar
                # exitosa una conexión o reconexión.
            except asyncio.CancelledError:
                # Se recibió señal de cancelación durante el apagado
                logger.info("Supervisión cancelada durante apagado")
                self._connected = False
                self._indexes_created = False
                # NO se descarta el cliente: se conservan las referencias
                # client/db para que disconnect() cierre los recursos.
                raise
            except Exception as e:
                # El ping falló: MongoDB podría haber caído
                if self._testing:
                    logger.warning("Ping a MongoDB de testing falló; conexión marcada como caída.")
                else:
                    logger.warning(
                        f"Ping a MongoDB falló: {e}. Marcando conexión como caída."
                    )
                # Marcar conexión como caída e índices no disponibles
                self._connected = False
                self._indexes_created = False
                if not is_recoverable_mongo_error(e):
                    self._supervision_error = e
                # No se reconecta, no se aplica backoff y NO se cierra ni
                # descarta el cliente: disconnect() es responsable del cierre.
                # Finalizar inmediatamente para que retry_connect tome el
                # control, independientemente de _supervision_shutdown.
                return

    async def start_supervision(self):
        """Inicia la tarea de supervisión en background.

        Crea y guarda una única tarea de supervisión. Si ya existe, la reutiliza.
        Debe llamarse después de una conexión exitosa a MongoDB.
        """
        # Evitar crear múltiples tareas
        if self._supervision_task is not None and not self._supervision_task.done():
            logger.warning("Ya existe una tarea de supervisión activa; se omite crear otra.")
            return

        self._supervision_task = asyncio.create_task(self._supervise_loop())
        logger.info("Tarea de supervisión MongoDB iniciada en background")

    async def stop_supervision(self):
        """Detiene la tarea de supervisión de forma gracefull.

        Cancela la tarea si sigue activa, espera su finalización y limpia
        la referencia incluso si la tarea ya había terminado por sí sola.
        """
        task = self._supervision_task
        # Limpiar la referencia siempre, incluso si la tarea ya terminó
        self._supervision_task = None
        if task is None:
            return
        if not task.done():
            task.cancel()
        try:
            # Esperar la finalización (también recupera el resultado/excepción
            # de una tarea ya terminada para evitar warnings de "never retrieved")
            await task
        except asyncio.CancelledError:
            logger.info("Tarea de supervisión MongoDB cancelada durante apagado")
        except Exception as e:
            logger.warning(f"La tarea de supervisión terminó con error: {e}")
        logger.info("Tarea de supervisión detenida")


# Función auxiliar para solicitar apagado ordenado del supervisor
async def request_supervision_shutdown():
    """Solicita al supervisor que termine su ciclo de forma ordenada.

    Esta función es llamada por retry_connect cuando necesita reconectar.
    El supervisor finalizará su ciclo actual y regresará, permitiendo
    que retry_connect aplique backoff y reconecte.
    """
    db_connection._supervision_shutdown = True


# Instancia global del gestor de MongoDB
db_connection = MongoDB()


# -----------------------------------------------------------------
# Función standalone para conexión con reintentos (usada en main.py lifespan)
# -----------------------------------------------------------------

async def retry_connect(
    manager: MongoDB | None = None,
    stop_event: asyncio.Event | None = None,
):
    """Connect an explicit manager to readiness, or supervise the API singleton.

    Worker lifecycles pass their owned manager and receive only a fully
    initialized connection. The zero-argument API continues supervising the
    shared singleton for its entire lifespan.
    """
    supervise = manager is None
    manager = db_connection if supervise else manager
    manager._retry_stop_event = stop_event
    try:
        while stop_event is None or not stop_event.is_set():
            supervision_error = getattr(manager, "_supervision_error", None)
            if supervise and supervision_error is not None:
                error = supervision_error
                manager._supervision_error = None
                raise error

            if supervise:
                should_connect = not manager.connected or not manager.indexes_ready
            else:
                # A worker calls this only before admission or after its prior
                # runner has drained. Always establish a fresh verified handle.
                should_connect = True

            if should_connect:
                try:
                    await manager.connect()
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    recoverable = (
                        is_recoverable_mongo_error(error)
                        or getattr(
                            manager,
                            "_last_connect_failure_recoverable",
                            False,
                        )
                    )
                    if not recoverable:
                        raise
                    if await _apply_manager_backoff(manager):
                        return
                    continue

            if not manager.connected or not manager.indexes_ready:
                raise RuntimeError(
                    "MongoDB connect returned before connection and indexes were ready"
                )

            if not supervise:
                return

            stop_supervision = getattr(manager, "stop_supervision", None)
            start_supervision = getattr(manager, "start_supervision", None)
            if callable(stop_supervision):
                await stop_supervision()
            manager._supervision_shutdown = False
            if callable(start_supervision):
                await start_supervision()

            manager._reconnect_requested = False
            while (
                manager.connected
                and not manager._reconnect_requested
                and (stop_event is None or not stop_event.is_set())
            ):
                if await _wait_or_stop(1, stop_event):
                    return

            if stop_event is not None and stop_event.is_set():
                return
            supervision_error = getattr(manager, "_supervision_error", None)
            if supervision_error is not None:
                error = supervision_error
                manager._supervision_error = None
                raise error
            if callable(stop_supervision):
                await stop_supervision()
            if await _apply_manager_backoff(manager):
                return
    except asyncio.CancelledError:
        stop_supervision = getattr(manager, "stop_supervision", None)
        if callable(stop_supervision):
            await stop_supervision()
        if hasattr(manager, "_connected"):
            manager._connected = False
        if hasattr(manager, "_indexes_created"):
            manager._indexes_created = False
        raise
    finally:
        manager._retry_stop_event = None


async def _wait_or_stop(
    delay: float,
    stop_event: asyncio.Event | None,
) -> bool:
    if stop_event is None:
        await asyncio.sleep(delay)
        return False
    sleeper = asyncio.create_task(asyncio.sleep(delay))
    stopper = asyncio.create_task(stop_event.wait())
    try:
        done, _ = await asyncio.wait(
            {sleeper, stopper},
            return_when=asyncio.FIRST_COMPLETED,
        )
        return stopper in done
    finally:
        for task in (sleeper, stopper):
            if not task.done():
                task.cancel()
        await asyncio.gather(sleeper, stopper, return_exceptions=True)


async def _apply_manager_backoff(manager: MongoDB) -> bool:
    if manager is db_connection:
        return await _apply_backoff()
    return await _apply_backoff(manager=manager)


async def _apply_backoff(manager: MongoDB | None = None):
    """Apply the existing capped sequence to the selected manager."""
    manager = manager or db_connection
    attempt_num = getattr(manager, "_retry_attempt", 0) + 1
    backoff = (
        _RETRY_BASE_DELAYS[attempt_num - 1]
        if attempt_num <= len(_RETRY_BASE_DELAYS)
        else _RETRY_MAX_SECONDS
    )
    manager._retry_attempt = attempt_num
    logger.info(
        "Reintentando conexi?n MongoDB en %ss (intento %s)",
        backoff,
        attempt_num,
    )
    return await _wait_or_stop(backoff, manager._retry_stop_event)
