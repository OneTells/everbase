from types import TracebackType

from asyncpg.pool import PoolAcquireContext

from everbase.connection import Connection


class AcquireContext:
    def __init__(self, context: PoolAcquireContext) -> None:
        self._context: PoolAcquireContext = context

    async def __aenter__(self) -> Connection:
        connection = await self._context.__aenter__()
        return Connection(connection)

    async def __aexit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None) -> None:
        await self._context.__aexit__(exc_type, exc, tb)
