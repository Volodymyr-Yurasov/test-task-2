"""catalog initial schema

Revision ID: 0001
Revises:
"""

import sqlalchemy as sa
from alembic import op
from shopflow_common.idempotency import idempotency_tables
from shopflow_common.outbox import outbox_tables
from sqlalchemy.dialects import postgresql as pg

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

STATUSES = ("held", "committed", "released", "expired", "returned")


def _uuid_pk() -> sa.Column:
    return sa.Column(
        "id", pg.UUID(as_uuid=True), primary_key=True, server_default=sa.text("gen_random_uuid()")
    )


def upgrade() -> None:
    status = pg.ENUM(*STATUSES, name="reservation_status", create_type=False)
    status.create(op.get_bind(), checkfirst=False)

    op.create_table(
        "products",
        _uuid_pk(),
        sa.Column("sku", sa.String(64), nullable=False, unique=True),
        sa.Column("name", sa.String(200), nullable=False),
        sa.Column("price_cents", sa.Integer, nullable=False),
        sa.CheckConstraint("price_cents >= 0", name="ck_products_price"),
    )
    op.create_table(
        "warehouses",
        _uuid_pk(),
        sa.Column("name", sa.String(100), nullable=False, unique=True),
        sa.Column("lat", sa.Float, nullable=False),
        sa.Column("lon", sa.Float, nullable=False),
        sa.CheckConstraint("lat BETWEEN -90 AND 90 AND lon BETWEEN -180 AND 180", name="ck_wh_geo"),
    )
    op.create_table(
        "stock",
        sa.Column(
            "product_id", pg.UUID(as_uuid=True), sa.ForeignKey("products.id"), nullable=False
        ),
        sa.Column(
            "warehouse_id", pg.UUID(as_uuid=True), sa.ForeignKey("warehouses.id"), nullable=False
        ),
        sa.Column("available", sa.Integer, nullable=False),
        sa.Column("reserved", sa.Integer, nullable=False, server_default="0"),
        sa.PrimaryKeyConstraint("product_id", "warehouse_id"),
        sa.CheckConstraint("available >= 0 AND reserved >= 0", name="ck_stock_non_negative"),
    )
    op.create_table(
        "reservations",
        _uuid_pk(),
        sa.Column("order_id", pg.UUID(as_uuid=True), nullable=False, unique=True),
        sa.Column("status", status, nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
    )
    op.create_index(
        "ix_reservations_held_expiry",
        "reservations",
        ["expires_at"],
        postgresql_where=sa.text("status = 'held'"),
    )
    op.create_table(
        "reservation_items",
        sa.Column(
            "reservation_id",
            pg.UUID(as_uuid=True),
            sa.ForeignKey("reservations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("product_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("warehouse_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("qty", sa.Integer, nullable=False),
        sa.PrimaryKeyConstraint("reservation_id", "product_id", "warehouse_id"),
        sa.ForeignKeyConstraint(
            ["product_id", "warehouse_id"], ["stock.product_id", "stock.warehouse_id"]
        ),
        sa.CheckConstraint("qty > 0", name="ck_items_qty"),
    )

    # Shared-library tables (outbox + idempotency keys, incl. the idempotency_status enum),
    # created from the library's own table definitions on a scratch MetaData.
    shared = sa.MetaData()
    outbox_tables(shared)
    idempotency_tables(shared)
    shared.create_all(op.get_bind())


def downgrade() -> None:
    shared = sa.MetaData()
    outbox_tables(shared)
    idempotency_tables(shared)
    shared.drop_all(op.get_bind())
    for table in ("reservation_items", "reservations", "stock", "warehouses", "products"):
        op.drop_table(table)
    pg.ENUM(name="reservation_status").drop(op.get_bind())
