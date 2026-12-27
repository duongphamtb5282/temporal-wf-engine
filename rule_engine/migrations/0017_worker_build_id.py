"""The build of the worker that ran a step or sent a request. Existing rows get none.

The default stays in the database: workers of the previous release insert rows without these
columns until a rolling deploy ends.

Each table is changed in a transaction of its own. Holding both locks at once could deadlock
with a running flow, which uses the tables in either order. A change that waits longer than
``lock_timeout`` for its lock is given up, so it does not hold up the flows that queue behind
it. Running the migration again then goes on where it stopped."""

from django.db import migrations, models


def _alter(table, change):
    return ["SET lock_timeout = '5s';", f"ALTER TABLE {table} {change};", "RESET lock_timeout;"]


def _add_build_id(model):
    table = f"rule_engine_{model}"
    return migrations.RunSQL(
        sql=_alter(
            table, "ADD COLUMN IF NOT EXISTS build_id varchar(200) DEFAULT '' NOT NULL"
        ),
        reverse_sql=_alter(table, "DROP COLUMN IF EXISTS build_id"),
        state_operations=[
            migrations.AddField(
                model_name=model,
                name="build_id",
                field=models.CharField(blank=True, db_default="", default="", max_length=200),
            )
        ],
    )


class Migration(migrations.Migration):
    atomic = False

    dependencies = [("rule_engine", "0016_waiting_runs_by_key")]

    operations = [_add_build_id("stepreceipt"), _add_build_id("flowsteprun")]
