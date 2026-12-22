import copy
from typing import Any

from granian import Granian
from granian.constants import Interfaces, Loops
from granian.log import LogLevels

from common.settings import ServiceSettings

_PROPAGATE_TO_ROOT: dict[str, Any] = {
    "loggers": {
        "_granian": {"handlers": [], "propagate": True},
        "granian.access": {"handlers": [], "propagate": True},
    },
}


def serve(
    target: str,
    address: str = "0.0.0.0",
    port: int = 8000,
    settings: ServiceSettings | None = None,
) -> None:
    """Run an ASGI app under Granian: one worker process, uvloop on Linux (loop `auto`).

    Granian's own log records propagate to the root logger that `configure_logging`
    set up, so they come out as the same JSON lines as the service's logs.
    """
    settings = settings or ServiceSettings()
    Granian(
        target,
        address=address,
        port=port,
        interface=Interfaces.ASGI,
        workers=1,
        loop=Loops.auto,
        log_level=LogLevels(settings.log_level.lower()),
        log_dictconfig=copy.deepcopy(_PROPAGATE_TO_ROOT),
    ).serve()
