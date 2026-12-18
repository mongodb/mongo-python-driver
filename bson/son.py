# Copyright 2009-present MongoDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Tools for creating and manipulating SON, the Serialized Ocument Notation.

Regular dictionaries can be used instead of SON objects, but not when the order
of keys is important. A SON object can be used just like a normal Python
dictionary.
"""

from __future__ import annotations

import copy
import re
import warnings
from collections.abc import Iterable, Iterator, Mapping
from collections.abc import Mapping as _Mapping
from re import Pattern
from typing import (
    Any,
    TypeVar,
    cast,
)

# This sort of sucks, but seems to be as good as it gets...
# This is essentially the same as re._pattern_type
RE_TYPE: type[Pattern[Any]] = type(re.compile(""))

_Key = TypeVar("_Key")
_Value = TypeVar("_Value")
_T = TypeVar("_T")


class SON(dict[_Key, _Value]):
    """SON data."""

    __keys: list[Any]

    def __init__(
        self,
        data: Mapping[_Key, _Value] | Iterable[tuple[_Key, _Value]] | None = None,
        **kwargs: Any,
    ) -> None:
        """SON data.

        A subclass of dict that maintains ordering of keys and provides a
        few extra niceties for dealing with SON. SON provides an API
        similar to collections.OrderedDict.
        """
        self.__keys = []
        dict.__init__(self)
        self.update(data)
        self.update(kwargs)

    def __new__(cls: type[SON[_Key, _Value]], *args: Any, **kwargs: Any) -> SON[_Key, _Value]:
        """Create a new SON instance with an empty key list."""
        instance = super().__new__(cls, *args, **kwargs)
        instance.__keys = []
        return instance

    def __repr__(self) -> str:
        """Return a representation of this SON."""
        result = [f"({key!r}, {self[key]!r})" for key in self.__keys]
        return "SON([{}])".format(", ".join(result))

    def __setitem__(self, key: _Key, value: _Value) -> None:
        """Set the given key to the given value, tracking key order."""
        if key not in self.__keys:
            self.__keys.append(key)
        dict.__setitem__(self, key, value)

    def __delitem__(self, key: _Key) -> None:
        """Remove the given key, tracking key order."""
        self.__keys.remove(key)
        dict.__delitem__(self, key)

    def copy(self) -> SON[_Key, _Value]:
        """Return a copy of this SON."""
        other: SON[_Key, _Value] = SON()
        other.update(self)
        return other

    # TODO this is all from UserDict.DictMixin. it could probably be made more
    # efficient.
    # second level definitions support higher levels
    def __iter__(self) -> Iterator[_Key]:
        """Iterate over the keys in insertion order."""
        yield from self.__keys

    def has_key(self, key: _Key) -> bool:
        """Check if the given key exists in this SON."""
        warnings.warn(
            "SON.has_key() is deprecated, use the in operator instead",
            DeprecationWarning,
            stacklevel=2,
        )
        return key in self.__keys

    def iterkeys(self) -> Iterator[_Key]:
        """Iterate over the keys in this SON."""
        warnings.warn(
            "SON.iterkeys() is deprecated, use the keys() method instead",
            DeprecationWarning,
            stacklevel=2,
        )
        return self.__iter__()

    # fourth level uses definitions from lower levels
    def itervalues(self) -> Iterator[_Value]:
        """Iterate over the values in this SON."""
        warnings.warn(
            "SON.itervalues() is deprecated, use the values() method instead",
            DeprecationWarning,
            stacklevel=2,
        )
        for _, v in self.items():  # noqa: PERF102
            yield v

    def values(self) -> list[_Value]:  # type: ignore[override]
        """Return the values in this SON as a list in key order."""
        return [v for _, v in self.items()]

    def clear(self) -> None:
        """Remove all keys and values from this SON."""
        self.__keys = []
        super().clear()

    def setdefault(self, key: _Key, default: _Value) -> _Value:
        """Return the value for the given key, setting a default if missing.

        Insert ``key`` with a value of ``default`` if ``key`` is not in this
        SON. Return the value for ``key`` if it is present, else ``default``.
        """
        try:
            return self[key]
        except KeyError:
            self[key] = default
        return default

    def pop(self, key: _Key, *args: _Value | _T) -> _Value | _T:
        """Remove the given key and return its value, or a default if missing.

        If the key is not found, return the default if given; otherwise,
        raise :class:`KeyError`.

        :raises TypeError: if more than one default is given.
        """
        if len(args) > 1:
            raise TypeError("pop expected at most 2 arguments, got " + repr(1 + len(args)))
        try:
            value = self[key]
        except KeyError:
            if args:
                return args[0]
            raise
        del self[key]
        return value

    def popitem(self) -> tuple[_Key, _Value]:
        """Remove and return the first key-value pair in insertion order.

        :raises KeyError: if this SON is empty.
        """
        try:
            k, v = next(iter(self.items()))
        except StopIteration:
            raise KeyError("container is empty") from None
        del self[k]
        return (k, v)

    def update(self, other: Any | None = None, **kwargs: _Value) -> None:
        """Update this SON with the given mapping or iterable of key-value pairs.

        If ``other`` has an ``items()`` method, set ``self[k] = v`` for each
        ``(k, v)`` pair it returns. Otherwise, if ``other`` has a ``keys``
        attribute, iterate over ``other`` to get the keys and set
        ``self[k] = other[k]`` for each one. Otherwise, ``other`` is treated as
        an iterable of ``(key, value)`` pairs. In every case, this is followed
        by setting ``self[k] = kwargs[k]`` for each keyword argument.
        """
        # Make progressively weaker assumptions about "other"
        if other is None:
            pass
        elif hasattr(other, "items"):
            for k, v in other.items():
                self[k] = v
        elif hasattr(other, "keys"):
            for k in other:
                self[k] = other[k]
        else:
            for k, v in other:
                self[k] = v
        if kwargs:
            self.update(kwargs)

    def get(  # type: ignore[override]
        self, key: _Key, default: _Value | _T | None = None
    ) -> _Value | _T | None:
        """Return the value for the given key, or a default if missing."""
        try:
            return self[key]
        except KeyError:
            return default

    def __eq__(self, other: object) -> bool:
        """Compare this SON to another object.

        Comparison to another SON is order-sensitive while comparison to a regular
        dictionary is order-insensitive.
        """
        if isinstance(other, SON):
            return len(self) == len(other) and list(self.items()) == list(other.items())
        return self.to_dict() == other

    __hash__ = None

    def __ne__(self, other: object) -> bool:
        """Compare this SON to another object for inequality."""
        return not self == other

    def __len__(self) -> int:
        """Return the number of keys in this SON."""
        return len(self.__keys)

    def to_dict(self) -> dict[_Key, _Value]:
        """Convert a SON document to a normal Python dictionary instance.

        This is trickier than just *dict(...)* because it needs to be
        recursive.
        """

        def transform_value(value: Any) -> Any:
            if isinstance(value, list):
                return [transform_value(v) for v in value]
            elif isinstance(value, _Mapping):
                return {k: transform_value(v) for k, v in value.items()}
            else:
                return value

        return cast("dict[_Key, _Value]", transform_value(dict(self)))

    def __deepcopy__(self, memo: dict[int, SON[_Key, _Value]]) -> SON[_Key, _Value]:
        """Return a deep copy of this SON, preserving regex values."""
        out: SON[_Key, _Value] = SON()
        val_id = id(self)
        if val_id in memo:
            return memo[val_id]
        memo[val_id] = out
        for k, v in self.items():
            if not isinstance(v, RE_TYPE):
                v = copy.deepcopy(v, memo)  # noqa: PLW2901
            out[k] = v
        return out
