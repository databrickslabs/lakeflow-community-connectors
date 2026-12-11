"""A process-local lock that survives pickling."""

import threading


class PicklableLock:
    """A lock that pickles by re-creating itself.

    Spark pickles the connector to ship it to executors, and a bare
    ``threading.Lock`` cannot be pickled. A fresh lock per copy is right: a
    lock only guards state within one process.
    """

    def __init__(self):
        self._lock = threading.Lock()

    def __enter__(self):
        return self._lock.__enter__()

    def __exit__(self, *exc_info):
        return self._lock.__exit__(*exc_info)

    def __getstate__(self):
        return {}

    def __setstate__(self, _state):
        self._lock = threading.Lock()
