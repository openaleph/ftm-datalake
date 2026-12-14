"""Paged text: all pages of a document in one text file, and an index of the
byte range of each page in it.

The text holds the pages joined by a form feed. The index is one pair of
unsigned 64-bit little-endian byte positions per page, ``(start, end)``, the
form feed outside of it.
"""

import struct
from typing import IO, Iterable

PAGE_SEPARATOR = b"\f"
"""Written between two pages"""

ENTRY_SIZE = 16
"""Bytes per page in the index"""


def write_pages(fh: IO[bytes], pages: Iterable[str]) -> bytes:
    """Write the pages to ``fh``, joined by a form feed.

    Args:
        fh: Binary handle to write the text to
        pages: The page texts in order, empty pages included

    Returns:
        The packed index of the page ranges
    """
    position = 0
    index = bytearray()
    for page in pages:
        if index:
            fh.write(PAGE_SEPARATOR)
            position += len(PAGE_SEPARATOR)
        data = page.encode()
        fh.write(data)
        index += struct.pack("<QQ", position, position + len(data))
        position += len(data)
    return bytes(index)


def index_range(number: int) -> tuple[int, int]:
    """Get the byte range in the index that holds the range of a page.

    Args:
        number: Page number, starting at 1

    Raises:
        ValueError: If ``number`` is lower than 1.
    """
    if number < 1:
        raise ValueError(f"Invalid page number: `{number}`")
    return (number - 1) * ENTRY_SIZE, number * ENTRY_SIZE


def unpack_range(data: bytes) -> tuple[int, int] | None:
    """Get the byte range of a page's text from its index entry. ``None`` if
    ``data`` is short, which is a page past the end of the index."""
    if len(data) < ENTRY_SIZE:
        return None
    start, end = struct.unpack("<QQ", data[:ENTRY_SIZE])
    return start, end


def count_pages(index_size: int) -> int:
    """Get the number of pages from the byte size of an index."""
    return index_size // ENTRY_SIZE
