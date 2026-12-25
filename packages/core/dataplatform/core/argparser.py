"""CLI argument inspection helpers for task entry points."""

from collections.abc import Sequence

from dataplatform.core.logger import get_logger

logger = get_logger(__name__)


def get_arguments(args: Sequence[str]) -> list[str]:
    """Return positional arguments excluding argv[0]."""
    logger.info("ARGUMENTS: %s", args)
    return list(args[1:])


def is_argument(args: Sequence[str], arg: str) -> bool:
    """Return True when arg is present in args."""
    present = arg in args
    logger.info("ARGUMENT %s: %s", arg, present)
    return present


def is_not_argument(args: Sequence[str], arg: str) -> bool:
    """Return True when arg is absent from args."""
    absent = arg not in args
    logger.info("ARGUMENT %s absent: %s", arg, absent)
    return absent
