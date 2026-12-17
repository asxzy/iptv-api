"""Tests for the pure retry-policy module (utils.retry_policy).

Run via:
    pytest tests/test_retry_policy.py -q
"""
import asyncio
import json
import os
import socket
import sys

import pytest

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import aiohttp
import m3u8
import requests

from utils.retry_policy import (
    CONTENT,
    SOURCE_RETRY_DELAYS,
    TRANSIENT,
    URL_RETRY_DELAYS,
    classify_exception,
    retry_delay,
)


def test_retry_ladder_constants():
    assert TRANSIENT == "transient"
    assert CONTENT == "content"
    assert URL_RETRY_DELAYS == (300, 1800, 7200, 21600, 86400)
    assert SOURCE_RETRY_DELAYS == (3600, 21600, 86400)


def test_timeout_classified_as_transient():
    assert classify_exception(asyncio.TimeoutError()) == TRANSIENT
    assert classify_exception(TimeoutError("slow")) == TRANSIENT
    assert classify_exception(socket.timeout("timed out")) == TRANSIENT
    assert classify_exception(requests.Timeout("requests timed out")) == TRANSIENT
    assert classify_exception(requests.ConnectTimeout("connect timed out")) == TRANSIENT
    assert classify_exception(requests.ReadTimeout("read timed out")) == TRANSIENT


def test_connection_and_protocol_errors_classified_as_transient():
    assert classify_exception(aiohttp.ClientPayloadError("truncated payload")) == TRANSIENT
    assert classify_exception(aiohttp.ClientConnectionError("connection dropped")) == TRANSIENT
    assert classify_exception(aiohttp.ServerTimeoutError("server timeout")) == TRANSIENT
    assert classify_exception(aiohttp.ClientOSError("socket error")) == TRANSIENT
    assert classify_exception(requests.ConnectionError("connection refused")) == TRANSIENT
    assert classify_exception(ConnectionError("broken pipe")) == TRANSIENT
    assert classify_exception(OSError("generic os error")) == TRANSIENT


def test_chained_generic_wrapper_classified_by_cause():
    try:
        try:
            raise TimeoutError("slow upstream")
        except TimeoutError as inner:
            raise Exception("failed retry max") from inner
    except Exception as outer:
        assert classify_exception(outer) == TRANSIENT

    try:
        try:
            raise aiohttp.ClientConnectionError("dropped")
        except aiohttp.ClientConnectionError as inner:
            raise RuntimeError("wrapper") from inner
    except RuntimeError as outer:
        assert classify_exception(outer) == TRANSIENT


def test_chained_generic_wrapper_classified_by_implicit_context():
    try:
        try:
            raise ValueError("bad content")
        except ValueError:
            raise Exception("failed retry max")
    except Exception as outer:
        assert classify_exception(outer) == CONTENT


def test_parse_or_content_error_classified_as_content():
    assert classify_exception(m3u8.ParseError(1, "#EXTM3U malformed")) == CONTENT
    assert classify_exception(ValueError("bad playlist")) == CONTENT
    assert classify_exception(UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid")) == CONTENT
    assert classify_exception(json.JSONDecodeError("bad", "{", 0)) == CONTENT
    assert classify_exception(aiohttp.ContentTypeError(None, ())) == CONTENT
    assert classify_exception(aiohttp.ClientResponseError(None, ())) == CONTENT
    assert classify_exception(requests.HTTPError("404 Not Found")) == CONTENT


def test_unknown_exception_defaults_to_transient():
    class WeirdUnknownError(Exception):
        pass

    assert classify_exception(RuntimeError("unexpected")) == TRANSIENT
    assert classify_exception(Exception("mystery")) == TRANSIENT
    assert classify_exception(WeirdUnknownError("???")) == TRANSIENT


def test_url_retry_ladder_escalates_and_caps():
    assert retry_delay(1) == 300
    assert retry_delay(2) == 1800
    assert retry_delay(3) == 7200
    assert retry_delay(4) == 21600
    assert retry_delay(5) == 86400
    # Beyond the ladder stays pinned at the 24h cap.
    assert retry_delay(6) == 86400
    assert retry_delay(50) == 86400
    # Explicit url scope and optional kind argument behave identically.
    assert retry_delay(2, kind=TRANSIENT, scope="url") == 1800
    assert retry_delay(3, scope="something-else") == 7200


def test_source_retry_ladder_escalates_and_caps():
    assert retry_delay(1, scope="source") == 3600
    assert retry_delay(2, scope="source") == 21600
    assert retry_delay(3, scope="source") == 86400
    assert retry_delay(4, scope="source") == 86400
    assert retry_delay(25, scope="source") == 86400


def test_retry_delay_treats_nonpositive_failures_as_first_step():
    assert retry_delay(0) == 300
    assert retry_delay(-1) == 300
    assert retry_delay(-100) == 300
    assert retry_delay(0, scope="source") == 3600
    assert retry_delay(-3, scope="source") == 3600


def test_module_import_is_lightweight():
    # utils.retry_policy should be importable without pulling in HTTP stacks.
    import subprocess

    code = (
        "import sys; import utils.retry_policy; "
        "assert 'aiohttp' not in sys.modules; "
        "assert 'requests' not in sys.modules; "
        "assert 'm3u8' not in sys.modules"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
