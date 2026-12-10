from contextlib import asynccontextmanager

from fastapi import FastAPI

from recipient.api import router
from recipient.models import Base
from recipient.projection import RecipientProjection
from shared.runtime import start_runtime


def create_app(session_factory=None, publisher=None) -> FastAPI:
    standalone = session_factory is None

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if not standalone:
            yield
            return
        runtime = start_runtime(
            group_id="recipient-module",
            db_name="recipient_db",
            metadata=Base.metadata,
            make_handler=lambda sf, _pub: RecipientProjection(sf).handle,
        )
        app.state.session_factory = runtime.session_factory
        app.state.publisher = runtime.publisher
        yield
        runtime.stop()

    app = FastAPI(title="Moduł odbiorcy", version="1.0", lifespan=lifespan,
                  description="Śledzenie przesyłki po numerze. Dane budowane wyłącznie ze zdarzeń z Kafki.")
    if not standalone:
        app.state.session_factory = session_factory
        app.state.publisher = publisher
        app.state.projection = RecipientProjection(session_factory)
    app.include_router(router)
    return app


app = create_app()
