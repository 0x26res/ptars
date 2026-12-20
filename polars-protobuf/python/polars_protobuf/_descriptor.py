"""Serialization of protobuf descriptors, to pass them to the Rust plugin."""

from __future__ import annotations

from functools import lru_cache

from google.protobuf.descriptor import Descriptor, FileDescriptor
from google.protobuf.descriptor_pb2 import FileDescriptorSet
from google.protobuf.message import Message


def get_descriptor(message: Descriptor | type[Message]) -> Descriptor:
    """Return the descriptor of a message type, given either of its forms."""
    descriptor = getattr(message, "DESCRIPTOR", message)
    if not isinstance(descriptor, Descriptor):
        raise TypeError(
            "Expecting a protobuf message class or its Descriptor, "
            f"got {type(message).__name__}"
        )
    return descriptor


@lru_cache(maxsize=64)
def serialize_file(file: FileDescriptor) -> bytes:
    """Serialize a file and all its dependencies to a `FileDescriptorSet`."""
    result = FileDescriptorSet()
    seen: set[str] = set()

    def add(current: FileDescriptor) -> None:
        if current.name in seen:
            return
        seen.add(current.name)
        # The Rust side needs each file after the ones it imports.
        for dependency in current.dependencies:
            add(dependency)
        current.CopyToProto(result.file.add())

    add(file)
    return result.SerializeToString()
