from io import BytesIO

import pytest

from ftm_lakehouse.logic.pages import (
    ENTRY_SIZE,
    count_pages,
    index_range,
    unpack_range,
    write_pages,
)

PAGES = ["first page", "", "zweite Seite: äöü €", "with a \f form feed", "last"]


def _read(text: bytes, index: bytes, number: int) -> str | None:
    start, end = index_range(number)
    page = unpack_range(index[start:end])
    if page is None:
        return None
    return text[page[0] : page[1]].decode()


def test_logic_pages_roundtrip():
    fh = BytesIO()
    index = write_pages(fh, PAGES)
    text = fh.getvalue()

    assert len(index) == len(PAGES) * ENTRY_SIZE
    lines = index.decode().splitlines()
    assert lines[0] == "000000000000 000000000010"
    assert lines[1] == "000000000011 000000000011"
    assert count_pages(len(index)) == len(PAGES)
    assert text == "\f".join(PAGES).encode()
    for number, page in enumerate(PAGES, 1):
        assert _read(text, index, number) == page
    assert _read(text, index, len(PAGES) + 1) is None


def test_logic_pages_empty():
    fh = BytesIO()
    index = write_pages(fh, [])
    assert fh.getvalue() == b""
    assert index == b""
    assert count_pages(len(index)) == 0
    assert _read(b"", index, 1) is None


def test_logic_pages_invalid_number():
    with pytest.raises(ValueError):
        index_range(0)
