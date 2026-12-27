from django.db import migrations, models

AUDIT = "rule_engine_flowaudit"
CHANGES = "rule_engine_flowchangeevent"
CONTROLS = "rule_engine_flowcontrolevent"

# A trigger and not a default: an INSERT can give its own value instead of a default. On the
# partitioned table it also counts for the partitions, those of today and those added later.
CREATE_TRIGGERS = """
CREATE FUNCTION rule_engine_note_transaction() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.transaction_id := pg_current_xact_id()::text::bigint;
    NEW.transaction_started_at := transaction_timestamp();
    RETURN NEW;
END $$;
""" + "".join(
    f"CREATE TRIGGER rule_engine_note_transaction BEFORE INSERT ON {table}"
    " FOR EACH ROW EXECUTE FUNCTION rule_engine_note_transaction();\n"
    for table in (CONTROLS, AUDIT, CHANGES)
)
DROP_TRIGGERS = "DROP FUNCTION rule_engine_note_transaction() CASCADE;"

# Give up rather than hold up the flows. A cancel writes its event first and the trail after it,
# so the locks are taken in that order too.
LOCK = f"SET LOCAL lock_timeout = '5s'; LOCK TABLE {CONTROLS}, {AUDIT}, {CHANGES};"


def _note(model):
    """The rows of today get 0 without being rewritten, and belong to the first anchor."""
    return [
        migrations.AddField(
            model_name=model,
            name='transaction_id',
            field=models.BigIntegerField(db_default=0, editable=False),
        ),
        migrations.AddField(
            model_name=model,
            name='transaction_started_at',
            field=models.DateTimeField(editable=False, null=True),
        ),
    ]


class Migration(migrations.Migration):

    dependencies = [
        ('rule_engine', '0018_release_key'),
    ]

    operations = [
        migrations.CreateModel(
            name='AuditAnchor',
            fields=[
                ('number', models.PositiveBigIntegerField(primary_key=True, serialize=False)),
                ('hour', models.DateTimeField(unique=True)),
                ('format', models.PositiveSmallIntegerField()),
                ('snapshot', models.TextField()),
                ('parts', models.JSONField()),
                ('previous_root', models.CharField(blank=True, max_length=64)),
                ('root', models.CharField(max_length=64)),
                ('handed_over_at', models.DateTimeField(null=True)),
            ],
        ),
        # The locks come last, so they are held for a moment only.
        migrations.RunSQL(LOCK, migrations.RunSQL.noop),
        *_note('flowcontrolevent'),
        *_note('flowaudit'),
        *_note('flowchangeevent'),
        migrations.RunSQL(CREATE_TRIGGERS, DROP_TRIGGERS),
        # The same on the way back, which begins here.
        migrations.RunSQL(migrations.RunSQL.noop, LOCK),
    ]
