import ssl
from pathlib import Path

from tandemetry.tls import verifying_context
from tests.tls_certificates import issue_tls_files


def test_the_context_checks_certificate_and_host_name_against_only_the_given_ca(
    tmp_path: Path,
) -> None:
    files = issue_tls_files(tmp_path)
    context = verifying_context(files.ca)
    assert context.verify_mode is ssl.CERT_REQUIRED
    assert context.check_hostname
    (authority,) = context.get_ca_certs()
    assert authority["subject"] == ((("commonName", "Tandemetry test CA"),),)


def test_without_a_ca_file_the_context_verifies_against_the_system_store() -> None:
    context = verifying_context(None)
    assert context.verify_mode is ssl.CERT_REQUIRED
    assert context.check_hostname
