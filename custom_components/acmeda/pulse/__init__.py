"""Rollease Acmeda Automate Pulse asyncio protocol implementation."""
import logging

from .hub import Hub
from .roller import Roller
from .room import Room
from .scene import Scene
from .timer import Timer
from .errors import (
    CannotConnectException,
    NotConnectedException,
    NotRunningException,
    InvalidResponseException,
)
from .const import UpdateType

__all__ = [
    "Hub",
    "Roller",
    "Room",
    "Scene",
    "Timer",
    "CannotConnectException",
    "NotConnectedException",
    "NotRunningException",
    "InvalidResponseException",
    "UpdateType",
]
__version__ = "0.4.7"
__author__ = "Alan Murray"

_LOGGER = logging.getLogger(__name__)
