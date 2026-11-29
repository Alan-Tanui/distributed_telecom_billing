"""Interface definitions, client stubs and server skeletons (Week 11).

    Client -> Client Stub -> Network -> Server Stub (skeleton) -> Server

An Interface names a service and the parameters of each method. From it:
  make_stub(interface, client)      the CLIENT stub: methods that check their arguments, marshal the call
                                    and hand it to the transport; the caller sees an ordinary object
  make_skeleton(interface, impl)    the SERVER stub: unmarshals, checks the arity, calls the real object
The two sides never share code except this definition, like an IDL file.
"""
import functools


class RpcError(Exception):
    """Base class of every RPC failure."""


class RpcTimeout(RpcError):
    pass


class RpcConnectionError(RpcError):
    pass


class RpcRemoteError(RpcError):
    """The server executed the call and the implementation raised."""

    def __init__(self, kind, message):
        super().__init__(f"{kind}: {message}")
        self.kind, self.message = kind, message


class Interface:
    def __init__(self, name, methods):
        self.name = name
        self.methods = {m: tuple(p) for m, p in methods.items()}

    def qualified(self, method):
        return f"{self.name}.{method}"


def make_stub(interface, client):
    """Return an object with one method per interface method; each accepts positional or keyword args."""
    cls = type(f"{interface.name}Stub", (), {"_client": client, "_interface": interface})

    def build(method, params):
        qualified = interface.qualified(method)

        @functools.wraps(build)
        def call(self, *args, **kwargs):
            if len(args) > len(params):
                raise TypeError(f"{qualified} takes {len(params)} arguments, got {len(args)}")
            values = list(args)
            for name in params[len(args):]:
                if name not in kwargs:
                    raise TypeError(f"{qualified}: missing argument {name!r}")
                values.append(kwargs.pop(name))
            sem = kwargs.pop("_sem", None)
            timeout = kwargs.pop("_timeout", None)
            if kwargs:
                raise TypeError(f"{qualified}: unexpected arguments {sorted(kwargs)}")
            return self._client.call(qualified, *values, _sem=sem, _timeout=timeout)
        call.__name__ = method
        return call

    for method, params in interface.methods.items():
        setattr(cls, method, build(method, params))
    return cls()


def make_skeleton(interface, impl):
    """Return {qualified method name: callable(args list)} that validates arity then calls `impl`."""
    table = {}
    for method, params in interface.methods.items():
        fn = getattr(impl, method)

        def dispatch(args, _fn=fn, _n=len(params), _q=interface.qualified(method)):
            if len(args) != _n:
                raise TypeError(f"{_q} expects {_n} arguments, got {len(args)}")
            return _fn(*args)
        table[interface.qualified(method)] = dispatch
    return table
