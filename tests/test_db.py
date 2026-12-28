"""The database connection."""

import ssl
from unittest.mock import patch

from custom_components.chronicle.db import _ssl_context


def test_ssl_context_does_not_read_the_ca_store():
    """Reading it from disk would block the event loop, and it isn't used."""
    with patch.object(ssl.SSLContext, "load_default_certs") as load:
        context = _ssl_context(True)
    load.assert_not_called()
    assert isinstance(context, ssl.SSLContext)
    assert context.verify_mode is ssl.CERT_NONE
    assert context.check_hostname is False


def test_no_ssl():
    assert _ssl_context(False) is False
