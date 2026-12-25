"""Standard structured logger factory for data platform modules."""

import logging


def get_logger(name: str = __name__) -> logging.Logger:
    """Return a module logger configured with ISO-8601 timestamps."""
    logging.basicConfig(
        level=logging.ERROR,
        format="%(asctime)s-%(relativeCreated)d %(levelname)s %(filename)s "
        "%(funcName)s:%(lineno)s : %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    logger = logging.getLogger(name)
    logger.setLevel(logging.DEBUG)
    return logger
