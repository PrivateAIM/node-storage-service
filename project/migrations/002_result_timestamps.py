"""Peewee migrations -- 002_result_timestamps.py.

Some examples (model - class or model name)::

    > Model = migrator.orm['table_name']            # Return model in current state by name
    > Model = migrator.ModelClass                   # Return model in current state by name

    > migrator.sql(sql)                             # Run custom SQL
    > migrator.run(func, *args, **kwargs)           # Run python function with the given args
    > migrator.create_model(Model)                  # Create a model (could be used as decorator)
    > migrator.remove_model(model, cascade=True)    # Remove a model
    > migrator.add_fields(model, **fields)          # Add fields (allow_not_null=True skips default)
    > migrator.change_fields(model, **fields)       # Change fields
    > migrator.remove_fields(model, *field_names, cascade=True)
    > migrator.rename_field(model, old_field_name, new_field_name)
    > migrator.rename_table(model, new_table_name)
    > migrator.add_index(model, *col_names, unique=False)
    > migrator.add_not_null(model, *field_names)
    > migrator.add_default(model, field_name, default)
    > migrator.add_constraint(model, name, sql)
    > migrator.drop_index(model, *col_names)
    > migrator.drop_not_null(model, *field_names)
    > migrator.drop_constraints(model, *constraints)

Note: a model created with migrator.create_model() can only be changed in a later migration.

"""

from contextlib import suppress
from datetime import datetime, timezone

import peewee as pw
from peewee_migrate import Migrator


with suppress(ImportError):
    pass


def utc_now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def migrate(migrator: Migrator, database: pw.Database, *, fake=False):
    """Write your migrations here."""

    migrator.add_fields(
        "result",
        created_at=pw.DateTimeField(null=False, default=utc_now),
        last_accessed=pw.DateTimeField(null=False, default=utc_now),
    )

    # Permanently deletes duplicates, keeping an arbitrary row of each
    migrator.sql("""
        DELETE FROM result a
        USING result b
        WHERE a.object_id = b.object_id
        AND a.ctid < b.ctid
    """)

    migrator.change_fields("result", object_id=pw.UUIDField(unique=True))

    migrator.drop_index("result", "client_id", "object_id")


def rollback(migrator: Migrator, database: pw.Database, *, fake=False):
    """Write your rollback migrations here."""
    migrator.drop_index("result", "object_id")

    migrator.change_fields("result", object_id=pw.UUIDField())

    migrator.remove_fields("result", "created_at", "last_accessed")

    migrator.add_index("result", "client_id", "object_id", unique=True)
