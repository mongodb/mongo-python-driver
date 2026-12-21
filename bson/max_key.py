# Copyright 2010-present MongoDB, Inc.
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

"""Representation for the MongoDB internal MaxKey type."""

from __future__ import annotations

from typing import Any


class MaxKey:
    """MongoDB internal MaxKey type."""

    __slots__ = ()

    _type_marker = 127

    def __getstate__(self) -> Any:
        """Get the state to use for pickling."""
        return {}

    def __setstate__(self, state: Any) -> None:
        """Set the state from unpickling."""

    def __eq__(self, other: object) -> bool:
        """Check if two instances are equal."""
        return isinstance(other, MaxKey)

    def __hash__(self) -> int:
        """Return the hash value."""
        return hash(self._type_marker)

    def __ne__(self, other: object) -> bool:
        """Check if two instances are not equal."""
        return not self == other

    def __le__(self, other: Any) -> bool:
        """Test if this instance is less than or equal to another."""
        return isinstance(other, MaxKey)

    def __lt__(self, dummy: Any) -> bool:
        """Test if this instance is less than another."""
        return False

    def __ge__(self, dummy: Any) -> bool:
        """Test if this instance is greater than or equal to another."""
        return True

    def __gt__(self, other: Any) -> bool:
        """Test if this instance is greater than another."""
        return not isinstance(other, MaxKey)

    def __repr__(self) -> str:
        """Return a string representation."""
        return "MaxKey()"
