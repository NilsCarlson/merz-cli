import logging

from merz_cli.config import LoggingConfig


def setup_logging(cfg: LoggingConfig) -> logging.Logger:
    logger = logging.getLogger("merz_cli")
    level = getattr(logging, cfg.log_level.upper(), logging.INFO)
    logger.setLevel(level)

    # Clear existing handlers to avoid duplicates across repeated setup calls
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()

    if cfg.log_file is not None:
        cfg.log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(cfg.log_file)
        file_handler.setLevel(level)
        file_handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
        )
        logger.addHandler(file_handler)
    else:
        logger.addHandler(logging.NullHandler())

    return logger
