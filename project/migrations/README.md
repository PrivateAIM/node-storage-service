# Database migrations

Migrations are done using [peewee-migrate](https://github.com/klen/peewee_migrate).

There are quality of life scripts to quickly create and execute migrations for the Storage Service via the command line.
After database models in `crud.py` were changed, a new migration with the name `migration_name` needs to be created.

```shell
python ./projects/migrations/scripts/create_migration.py <migration_name>
```

If you want to apply migrations to a database, use the following command.

```shell
python ./project/migrations/scripts/migrate.py
```
