"""Observe wire attempts below SDK retries for individual DQL expressions."""
from collections import Counter
from contextlib import contextmanager
from threading import Lock


@contextmanager
def dql_rpc_attempts(*clients):
    counts = Counter()
    lock = Lock()
    originals = []

    class ObservedCall:
        def __init__(self, call):
            self.call = call

        def record(self, request):
            if hasattr(request, "requests"):
                expressions = {subrequest.dsl for subrequest in request.requests}
                assert len(expressions) == 1, "Expected a shared filter for all HybridSearch branches"
                (expression,) = expressions
            else:
                expression = request.dsl if hasattr(request, "dsl") else request.expr
            with lock:
                counts[expression] += 1

        def __call__(self, request, *args, **kwargs):
            self.record(request)
            return self.call(request, *args, **kwargs)

        def future(self, request, *args, **kwargs):
            self.record(request)
            return self.call.future(request, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self.call, name)

    try:
        for client in clients:
            stub = client._get_connection()._stub
            for name in ("Search", "HybridSearch", "Query"):
                call = getattr(stub, name, None)
                if call is None:
                    continue
                originals.append((stub, name, call))
                setattr(stub, name, ObservedCall(call))
        yield counts
    finally:
        for stub, name, call in reversed(originals):
            setattr(stub, name, call)
