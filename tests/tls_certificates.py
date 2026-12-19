from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from ipaddress import IPv4Address
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

SERVER_NAMES = ("localhost",)
SERVER_ADDRESSES = (IPv4Address("127.0.0.1"),)
VALIDITY = timedelta(days=1)
PUBLIC_MODE = 0o644
TRAVERSABLE_MODE = 0o755


@dataclass(frozen=True)
class TlsFiles:
    """PEM files of a test CA, a server certificate it signed for localhost, and an unrelated CA."""

    ca: Path
    certificate: Path
    key: Path
    keystore: Path
    foreign_ca: Path


def _named(common_name: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])


def _authority(common_name: str) -> tuple[ec.EllipticCurvePrivateKey, x509.Certificate]:
    key = ec.generate_private_key(ec.SECP256R1())
    now = datetime.now(UTC)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(_named(common_name))
        .issuer_name(_named(common_name))
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + VALIDITY)
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .sign(key, hashes.SHA256())
    )
    return key, certificate


def _server(
    authority_key: ec.EllipticCurvePrivateKey, authority: x509.Certificate
) -> tuple[ec.EllipticCurvePrivateKey, x509.Certificate]:
    key = ec.generate_private_key(ec.SECP256R1())
    now = datetime.now(UTC)
    names: list[x509.GeneralName] = [x509.DNSName(name) for name in SERVER_NAMES]
    names += [x509.IPAddress(address) for address in SERVER_ADDRESSES]
    certificate = (
        x509.CertificateBuilder()
        .subject_name(_named(SERVER_NAMES[0]))
        .issuer_name(authority.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + VALIDITY)
        .add_extension(x509.SubjectAlternativeName(names), critical=False)
        .add_extension(x509.ExtendedKeyUsage([x509.OID_SERVER_AUTH]), critical=False)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(authority_key.public_key()),
            critical=False,
        )
        .sign(authority_key, hashes.SHA256())
    )
    return key, certificate


def _write(path: Path, content: bytes) -> Path:
    path.write_bytes(content)
    path.chmod(PUBLIC_MODE)
    return path


def _pem(certificate: x509.Certificate) -> bytes:
    return certificate.public_bytes(serialization.Encoding.PEM)


def issue_tls_files(directory: Path) -> TlsFiles:
    """Write a fresh test PKI to `directory`, every file readable by any container user."""
    directory.chmod(TRAVERSABLE_MODE)
    authority_key, authority = _authority("Tandemetry test CA")
    key, certificate = _server(authority_key, authority)
    _, foreign = _authority("Unrelated test CA")
    private_key = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    return TlsFiles(
        ca=_write(directory / "ca.crt", _pem(authority)),
        certificate=_write(directory / "server.crt", _pem(certificate)),
        key=_write(directory / "server.key", private_key),
        keystore=_write(directory / "server.pem", private_key + _pem(certificate)),
        foreign_ca=_write(directory / "foreign-ca.crt", _pem(foreign)),
    )
