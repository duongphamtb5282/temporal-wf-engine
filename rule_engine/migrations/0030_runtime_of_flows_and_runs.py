"""Which runtime executes a flow and its runs, and what that runtime has acknowledged.

The defaults stay in the database: workers of the previous release insert rows without these
columns until a rolling deploy ends. As in 0017, each table is changed in a transaction of its own,
because holding two locks at once could deadlock with a running flow. A change that waits longer
than ``lock_timeout`` is given up. Running the migration again then goes on where it stopped."""

from django.db import migrations, models


def _alter(model, *changes):
    return [
        "SET lock_timeout = '5s';",
        f"ALTER TABLE rule_engine_{model} {', '.join(changes)};",
        "RESET lock_timeout;",
    ]


def _add_columns(model, columns, before_reverse=()):
    """``columns`` has the SQL type and the field of each new column."""
    return migrations.RunSQL(
        sql=_alter(
            model, *(f"ADD COLUMN IF NOT EXISTS {name} {sql}" for name, (sql, _) in columns.items())
        ),
        reverse_sql=[
            *before_reverse,
            *_alter(model, *(f"DROP COLUMN IF EXISTS {name}" for name in columns)),
        ],
        state_operations=[
            migrations.AddField(model_name=model, name=name, field=field)
            for name, (_, field) in columns.items()
        ],
    )


def _runtime():
    return (
        "varchar(64) DEFAULT 'postgres' NOT NULL",
        models.CharField(db_default="postgres", default="postgres", max_length=64),
    )


def _time():
    return "timestamp with time zone NULL", models.DateTimeField(blank=True, null=True)


KINDS = [("FORWARD", "Forward"), ("COMPENSATION", "Compensation"), ("CONFIRM", "Confirm")]
STATES = [
    ("SENT", "Sent, no answer recorded yet"),
    ("DONE", "Done"),
    ("UNKNOWN", "May have taken effect"),
    ("VOID", "Certainly had no effect"),
    ("ABANDONED", "Had no effect and must not have one"),
]


class Migration(migrations.Migration):
    atomic = False

    dependencies = [("rule_engine", "0025_restore_action")]

    operations = [
        _add_columns("flow", {"runtime": _runtime()}),
        _add_columns(
            "flowrun",
            {
                "runtime": _runtime(),
                "runtime_ack_at": _time(),
                "cancel_ack_at": _time(),
                "runtime_run_id": (
                    "varchar(64) DEFAULT '' NOT NULL",
                    models.CharField(blank=True, db_default="", default="", max_length=64),
                ),
            },
        ),
        _add_columns("flowsignal", {"runtime_ack_at": _time()}),
        _add_columns(
            "stepreceipt",
            {
                "kind": (
                    "varchar(12) DEFAULT 'FORWARD' NOT NULL",
                    models.CharField(
                        choices=KINDS, db_default="FORWARD", default="FORWARD", max_length=12
                    ),
                )
            },
            # The previous release would take a state that it does not know for a possible effect.
            before_reverse=[
                "UPDATE rule_engine_stepreceipt SET state = 'VOID' WHERE state = 'ABANDONED';"
            ],
        ),
        # Only the choices change, which the database does not know.
        migrations.AlterField(
            model_name="stepreceipt",
            name="state",
            field=models.CharField(choices=STATES, max_length=10),
        ),
    ]
