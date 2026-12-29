import pytest

from holdfast.broker import Broker, Config


class Clock:
    """A clock that moves only when a test moves it."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def make_broker(tmp_path, clock):
    """Builds brokers on one data directory, so a test can restart by making a second one."""

    def make(**settings) -> Broker:
        settings = {"recovery_grace": 0, "backoff_base": 10, **settings}
        return Broker(tmp_path / "data", Config(**settings), clock)

    return make
