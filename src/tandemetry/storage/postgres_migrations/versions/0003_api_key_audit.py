import sqlalchemy as sa
from alembic import op

revision = "0003"
down_revision = "0002"

REFUSE_CHANGE = """
CREATE FUNCTION refuse_api_key_audit_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'api_key_audit is append-only';
END
$$
"""
APPEND_ONLY = """
CREATE TRIGGER api_key_audit_append_only
BEFORE UPDATE OR DELETE OR TRUNCATE ON api_key_audit
FOR EACH STATEMENT EXECUTE FUNCTION refuse_api_key_audit_change()
"""


def upgrade() -> None:
    op.create_table(
        "api_key_audit",
        sa.Column("id", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("action", sa.String(length=16), nullable=False),
        sa.Column("outcome", sa.String(length=16), nullable=False),
        sa.Column("key_id", sa.String(length=8), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=True),
        sa.Column("scopes", sa.ARRAY(sa.String(length=64)), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("actor", sa.String(length=200), nullable=False),
        sa.Column("reason", sa.String(length=500), nullable=True),
        sa.Column(
            "database_user",
            sa.String(length=63),
            server_default=sa.text("SESSION_USER"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("api_key_audit_pkey")),
    )
    op.execute(REFUSE_CHANGE)
    op.execute(APPEND_ONLY)


def downgrade() -> None:
    op.drop_table("api_key_audit")
    op.execute("DROP FUNCTION refuse_api_key_audit_change()")
