from datetime import datetime, timezone, timedelta
from typing import ClassVar

import peewee as pw
import playhouse.shortcuts


proxy = pw.DatabaseProxy()


def utc_now():
    """Current UTC time. Replaces the timezone info because it isn't kept by Postgres."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


class BaseModel(pw.Model):
    class Meta:
        database = proxy
        model_metadata_class = playhouse.shortcuts.ThreadSafeDatabaseMetadata


class Tag(BaseModel):
    tag_name = pw.CharField(null=False)
    project_id = pw.CharField(null=False)

    class Meta:
        indexes = ((("tag_name", "project_id"), True),)


class Result(BaseModel):
    stale_threshold: ClassVar[timedelta]

    client_id = pw.CharField(null=False)
    object_id = pw.UUIDField(null=False, unique=True)
    filename = pw.CharField(null=False)
    created_at = pw.DateTimeField(null=False, default=utc_now)
    last_accessed = pw.DateTimeField(null=False, default=utc_now)

    def touch(self):
        """Updates the last accessed time if the result is stale."""
        now = utc_now()
        if self.last_accessed < now - self.stale_threshold:
            self.last_accessed = now
            self.save(only=[type(self).last_accessed])


class TaggedResult(BaseModel):
    tag = pw.ForeignKeyField(Tag, null=False, on_delete="CASCADE")
    result = pw.ForeignKeyField(Result, null=False, on_delete="CASCADE")
