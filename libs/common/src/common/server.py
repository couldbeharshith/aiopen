from granian import Granian
from granian.constants import Interfaces, Loops


def serve(target: str, address: str = "0.0.0.0", port: int = 8000) -> None:
    Granian(target, address=address, port=port, interface=Interfaces.ASGI, loop=Loops.auto).serve()
