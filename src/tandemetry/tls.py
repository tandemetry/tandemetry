import ssl
from pathlib import Path


def verifying_context(ca_file: Path | None) -> ssl.SSLContext:
    """A client TLS context verifying certificate and host name by `ca_file` or the system CAs."""
    return ssl.create_default_context(cafile=ca_file)
