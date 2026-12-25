import logging.config
import pickle
import random
import sys
from pathlib import Path

from bindingtester import LOGGING, bindingtester, util

output, *arguments = sys.argv[1:]
args = bindingtester.parse_args(arguments)
logging.config.dictConfig(LOGGING)
util.initialize_logger_level(args.logging_level)
random.seed(args.seed)
runner = bindingtester.TestRunner(args)
collect = runner._get_results
recorded = {}


def remember(subspace, instruction_index=None):
    recorded[subspace.key()] = collect(subspace, instruction_index)
    return recorded[subspace.key()]


runner._get_results = remember
code = runner.run_test()
specifications = [
    (specification, recorded.get(specification.subspace.key(), []))
    for specification in runner.test.get_result_specifications()
]
Path(output).write_bytes(pickle.dumps(specifications))
sys.exit(code)
