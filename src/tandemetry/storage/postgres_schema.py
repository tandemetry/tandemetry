from sqlalchemy import ARRAY, Column, DateTime, LargeBinary, MetaData, String, Table

from tandemetry.auth.api_keys import ID_LENGTH, MAX_NAME_LENGTH

NAMING_CONVENTION = {
    "pk": "%(table_name)s_pkey",
    "uq": "%(table_name)s_%(column_0_N_name)s_key",
    "ix": "%(table_name)s_%(column_0_N_name)s_idx",
    "fk": "%(table_name)s_%(column_0_N_name)s_fkey",
    "ck": "%(table_name)s_%(constraint_name)s_check",
}

METADATA = MetaData(naming_convention=NAMING_CONVENTION)

API_KEYS = Table(
    "api_keys",
    METADATA,
    Column("id", String(ID_LENGTH), primary_key=True),
    Column("name", String(MAX_NAME_LENGTH), nullable=False),
    Column("secret_sha256", LargeBinary(32), nullable=False),
    Column("scopes", ARRAY(String(64)), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
    Column("revoked_at", DateTime(timezone=True)),
    Column("last_used_at", DateTime(timezone=True)),
)

WEBHOOK_DELIVERIES = Table(
    "webhook_deliveries",
    METADATA,
    Column("body_sha256", LargeBinary(32), primary_key=True),
    Column("received_at", DateTime(timezone=True), nullable=False, index=True),
)
