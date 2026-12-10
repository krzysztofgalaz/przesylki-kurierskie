from contextlib import asynccontextmanager

from fastapi import FastAPI

from courier.api import router
from courier.models import Base
from courier.projection import CourierProjection
from shared.runtime import start_runtime

def create_app(session_factory=None, publisher=None) -> FastAPI:
    standalone = session_factory is None

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if not standalone:
            yield
            return
        runtime = start_runtime(
            group_id="courier-module",
            db_name="courier_db",
            metadata=Base.metadata,
            make_handler=lambda sf, pub: CourierProjection(sf, pub).handle,
        )
        app.state.session_factory = runtime.session_factory
        app.state.publisher = runtime.publisher
        yield
        runtime.stop()

    app = FastAPI(title="Moduł kuriera", version="1.0", lifespan=lifespan,
                  description="Odbiór i doręczanie przesyłek. Komunikacja z innymi modułami wyłącznie przez Kafkę.")
    if not standalone:
        app.state.session_factory = session_factory
        app.state.publisher = publisher
        app.state.projection = CourierProjection(session_factory, publisher)
    app.include_router(router)
    return app


app = create_app()
