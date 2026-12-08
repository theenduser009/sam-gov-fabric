"""Read public IRS filing indexes and ZIP members using HTTPS."""

import io
from http.client import HTTPException
import struct
import zlib
import re
import shutil
from pathlib import Path
from zipfile import BadZipFile
from urllib.error import HTTPError
from urllib.request import Request, urlopen

IRS_DOWNLOADS = "https://www.irs.gov/charities-non-profits/form-990-series-downloads"
IRS_XML = "https://apps.irs.gov/pub/epostcard/990/xml"


def download(url, path, *, refresh=False):
    """Cache a complete download, leaving no partial file at the final path."""
    if path.exists() and not refresh:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(path.suffix + ".partial")
    for attempt in range(3):
        try:
            with urlopen(url, timeout=60) as response, partial.open("wb") as output:
                shutil.copyfileobj(response, output)
                length = response.headers.get("Content-Length")
                if length is not None and output.tell() != int(length):
                    raise OSError(f"Incomplete IRS download: {url}")
            partial.replace(path)
            return
        except (OSError, HTTPException) as error:
            permanent = isinstance(error, HTTPError) and error.code < 500
            if permanent or attempt == 2:
                raise
        finally:
            partial.unlink(missing_ok=True)


def archive_links(page, year):
    pattern = rf'href="({re.escape(IRS_XML)}/{year}/[A-Za-z0-9_.-]+\.zip)"'
    return list(dict.fromkeys(re.findall(pattern, page)))


class ArchiveReader(io.RawIOBase):
    """Read ZIP directories and selected members without downloading whole archives."""

    def __init__(self, url):
        self.url = url
        self.position = 0
        self.etag = None
        self.start, self.size, self.data = self._request("-65536")

    def _request(self, byte_range):
        headers = {"Range": f"bytes={byte_range}"}
        if self.etag:
            headers["If-Match"] = self.etag
        with urlopen(Request(self.url, headers=headers), timeout=60) as response:
            match = re.fullmatch(
                r"bytes (\d+)-(\d+)/(\d+)", response.headers.get("Content-Range", "")
            )
            if response.status != 206 or not match:
                raise OSError(f"IRS archive did not honor byte range: {self.url}")
            self.etag = response.headers.get("ETag", self.etag)
            start, end, size = map(int, match.groups())
            if byte_range.startswith("-"):
                expected = (max(0, size - int(byte_range[1:])), size - 1)
            else:
                expected = tuple(map(int, byte_range.split("-")))
            if (start, end) != expected:
                raise OSError(f"Unexpected IRS archive byte range: {self.url}")
            data = response.read()
        if len(data) != end - start + 1:
            raise OSError(f"Incomplete IRS archive byte range: {self.url}")
        return start, size, data

    def seekable(self):
        return True

    def readable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=io.SEEK_SET):
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self.position, io.SEEK_END: self.size}
        position = base[whence] + offset
        if position < 0:
            raise OSError("Cannot seek before the start of a ZIP archive")
        self.position = position
        return position

    def read(self, size=-1):
        end = self.size if size < 0 else min(self.size, self.position + size)
        if end <= self.position:
            return b""
        if not (self.start <= self.position and end <= self.start + len(self.data)):
            start, archive_size, data = self._request(f"{self.position}-{end - 1}")
            if archive_size != self.size:
                raise OSError(f"IRS archive size changed during the download: {self.url}")
            self.start, self.data = start, data
        result = self.data[self.position - self.start:end - self.start]
        self.position = end
        return result


def read_member(archive, reader, entry):
    if entry.compress_type != 9:
        return archive.read(entry)

    # Some IRS batches use ZIP method 9 (Deflate64), which zipfile cannot decode.
    try:
        from inflate64 import Inflater
    except ImportError as error:
        raise RuntimeError("Install requirements.txt for IRS Deflate64 ZIP files") from error

    reader.seek(entry.header_offset)
    header = reader.read(30)
    if len(header) != 30 or header[:4] != b"PK\x03\x04":
        raise BadZipFile("Invalid IRS ZIP member header")
    filename_length, extra_length = struct.unpack_from("<HH", header, 26)
    reader.seek(filename_length + extra_length, io.SEEK_CUR)
    compressed = reader.read(entry.compress_size)
    data = Inflater().inflate(compressed)
    if len(data) != entry.file_size or zlib.crc32(data) != entry.CRC:
        raise BadZipFile(f"IRS ZIP member failed verification: {entry.filename}")
    return data
