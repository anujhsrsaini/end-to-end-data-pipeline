"""Entry point for `python -m src.extract` -- runs every source extractor."""

import logging

from src.extract import run_all

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    run_all()
