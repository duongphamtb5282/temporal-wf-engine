"""Every existing version and run gets 1, the behaviour it has today.

Written as SQL because Django drops the default again after adding a column. It must stay:
workers of the previous release insert rows without this column until a rolling deploy ends.

Each table is changed in a transaction of its own. Holding both locks at once could deadlock
with a running flow, which locks the tables in the other order. A change that waits longer than
``lock_timeout`` for its lock is given up, so it does not hold up the flows that queue behind
it. Running the migration again then goes on where it stopped."""

from django.db import migrations, models


def _alter(table, change):
    return ["SET lock_timeout = '5s';", f"ALTER TABLE {table} {change};", "RESET lock_timeout;"]


def _add_semantics_version(model):
    table = f"rule_engine_{model}"
    return migrations.RunSQL(
        sql=_alter(
            table, "ADD COLUMN IF NOT EXISTS semantics_version smallint DEFAULT 1 NOT NULL"
        ),
        reverse_sql=_alter(table, "DROP COLUMN IF EXISTS semantics_version"),
        state_operations=[
            migrations.AddField(
                model_name=model,
                name="semantics_version",
                field=models.SmallIntegerField(default=1),
            )
        ],
    )


class Migration(migrations.Migration):
    atomic = False

    dependencies = [("rule_engine", "0006_connector_require_auth")]

    operations = [_add_semantics_version("flowversion"), _add_semantics_version("flowrun")]
