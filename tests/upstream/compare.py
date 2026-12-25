import logging.config
import pickle
import sys
from pathlib import Path

from bindingtester import LOGGING, bindingtester, util

logging.config.dictConfig(LOGGING)
util.initialize_logger_level("INFO")
official, rust = (pickle.loads(Path(path).read_bytes()) for path in sys.argv[1:])
compared = 0
incorrect = abs(len(official) - len(rust))
filtered = False
for (specification, expected), (_, actual) in zip(official, rust):
    results = bindingtester.ResultSet(specification)
    results.add("official", expected)
    results.add("rust", actual)
    errors, has_filtered = results.check_for_errors()
    compared += max(len(expected), len(actual))
    incorrect += errors
    filtered = filtered or has_filtered
print(f"SUMMARY compared={compared} incorrect={incorrect} filtered={int(filtered)}")
sys.exit(incorrect > 0 and not filtered)
