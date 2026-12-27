"""Calls stored as data: what a call is, what a function accepts, and the functions a call may name."""

import inspect
from collections.abc import Callable, Mapping
from typing import Any, NotRequired, Required, TypedDict, get_type_hints

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, with_config


class CallSpec(BaseModel):
    """A call stored as data: the name of a function and the keyword arguments to call it with."""

    functionName:   str
    kwargs:         dict[str, Any] = Field(default_factory=dict)

    def __repr__(self) -> str:
        return f"{self.functionName}({', '.join(f'{name}={value!r}' for name, value in self.kwargs.items())})"


def declared[T](cls: type, kind: type[T]) -> dict[str, T]:
    """What a class declares of one kind, its parents' included. The nearest definition of a name counts,
    so a subclass that redefines it as something else takes it away."""

    attributes: dict[str, Any] = {}

    for base in reversed(cls.__mro__):
        attributes.update(vars(base))

    return {name: value for name, value in attributes.items() if isinstance(value, kind)}


def argumentsOf(func: Callable) -> TypeAdapter[dict[str, Any]]:
    """What a call of `func` may pass: each parameter as it is annotated, required unless it has a default,
    and other names only if it takes **kwargs. Arguments left out stay out: the function has its defaults."""

    hints = get_type_hints(func, include_extras=True)
    fields: dict[str, Any] = {}
    extra = "forbid"

    for name, parameter in inspect.signature(func).parameters.items():
        if parameter.kind is parameter.VAR_KEYWORD:
            extra = "allow"
        elif parameter.kind in (parameter.POSITIONAL_ONLY, parameter.VAR_POSITIONAL):
            raise TypeError(f"{func.__name__} takes {name} by position, and a stored call passes keyword arguments only")
        else:
            fields[name] = (Required if parameter.default is parameter.empty else NotRequired)[hints.get(name, Any)]

    # a TypedDict and not a model, so a parameter may have a name that a field may not
    arguments = TypedDict(func.__name__, fields)        # type: ignore

    return TypeAdapter(with_config(ConfigDict(extra=extra, arbitrary_types_allowed=True))(arguments))       # type: ignore


class Functions:
    """The functions stored calls may name. A call is checked against the signature when it is stored, so a
    bad one never is, and again when it runs, so the function gets the types it declares."""

    def __init__(self, kind: str, functions: Mapping[str, Callable], arguments: Mapping[str, TypeAdapter]):
        self.kind = kind
        self.functions = functions
        self.arguments = arguments

    def __call__(self, functionName: str, /, **kwargs: Any) -> CallSpec:
        """A checked call of the function of this name."""

        return self.check(CallSpec(functionName=functionName, kwargs=kwargs))

    def _checked(self, call: CallSpec) -> dict[str, Any]:
        if call.functionName not in self.functions:
            raise LookupError(f"there is no {self.kind} {call.functionName}")

        return self.arguments[call.functionName].validate_python(call.kwargs, by_alias=True, by_name=True)

    def check(self, call: CallSpec) -> CallSpec:
        """The call unchanged, or an error: LookupError if there is no such function, pydantic's
        ValidationError if the arguments do not fit it."""

        self._checked(call)

        return call

    def run(self, call: CallSpec) -> Any:
        return self.functions[call.functionName](**self._checked(call))
