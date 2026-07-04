from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings

engine = create_async_engine(
    settings.database_url,
    echo=False,
    pool_size=10,
    max_overflow=20,
    pool_pre_ping=True,
)

SessionLocal = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


async def get_session() -> AsyncSession:
    """FastAPI dependency: one session per request."""
    async with SessionLocal() as session:
        yield session


def vec_literal(embedding: list[float]) -> str:
    """Render a Python vector as pgvector's text form: '[0.1,0.2,...]'.

    We bind this as a string and cast `::vector` in SQL — robust across drivers
    and avoids per-connection type registration.
    """
    return "[" + ",".join(f"{x:.8f}" for x in embedding) + "]"
