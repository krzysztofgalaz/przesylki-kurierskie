from contextlib import asynccontextmanager

from fastapi import FastAPI

from sender.api import router
from sender.models import Base
from sender.projection import SenderProjection
from shared.runtime import start_runtime

def create_app(session_factory=None, publisher=None) -> FastAPI:
    standalone = session_factory is None

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if not standalone:
            yield
            return
        runtime = start_runtime(
            group_id="sender-module",
            db_name="sender_db",
            metadata=Base.metadata,
            make_handler=lambda sf, _pub: SenderProjection(sf).handle,
        )
        app.state.session_factory = runtime.session_factory
        app.state.publisher = runtime.publisher
        yield
        runtime.stop()

    app = FastAPI(title="Moduł nadawcy", version="1.0", lifespan=lifespan,
                  description="Rejestracja przesyłek. Komunikacja z innymi modułami wyłącznie przez Kafkę.")
    if not standalone:
        app.state.session_factory = session_factory
        app.state.publisher = publisher
        app.state.projection = SenderProjection(session_factory)
    app.include_router(router)
    return app


app = create_app()
