from django.db import migrations, models
import django.db.models.deletion

# Whatever makes a version live leaves a record: this release, direct SQL, and above all the
# workers of the previous release, which know nothing of approvals and go on publishing until the
# rolling deploy ends. A version without a hash gets none, and the next migration names it.
#
# The migration that makes the database refuse unapproved versions (T23) must drop this again.
RECORD_WHAT_GOES_LIVE = """
CREATE FUNCTION rule_engine_record_live_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO rule_engine_flowapproval AS known (version_id, definition_hash, basis, created_at)
    SELECT id, definition_hash, 'BEFORE_APPROVAL', now()
    FROM rule_engine_flowversion
    WHERE id = NEW.active_version_id AND definition_hash <> ''
    ON CONFLICT (version_id) DO UPDATE
        SET definition_hash = EXCLUDED.definition_hash, created_at = EXCLUDED.created_at
        WHERE known.basis = 'BEFORE_APPROVAL'
            AND known.definition_hash <> EXCLUDED.definition_hash;
    RETURN NULL;
END;
$$;
CREATE TRIGGER rule_engine_record_live_version
    AFTER INSERT OR UPDATE OF active_version_id ON rule_engine_flow
    FOR EACH ROW WHEN (NEW.active_version_id IS NOT NULL)
    EXECUTE FUNCTION rule_engine_record_live_version();
"""

FORGET = """
SET LOCAL lock_timeout = '5s';
DROP TRIGGER rule_engine_record_live_version ON rule_engine_flow;
DROP FUNCTION rule_engine_record_live_version();
"""


class Migration(migrations.Migration):

    dependencies = [
        ('rule_engine', '0021_submissions'),
    ]

    operations = [
        migrations.CreateModel(
            name='FlowApproval',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('definition_hash', models.CharField(max_length=64)),
                ('basis', models.CharField(choices=[('BEFORE_APPROVAL', 'Published before approval was required')], max_length=20)),
                ('created_at', models.DateTimeField()),
                ('version', models.OneToOneField(on_delete=django.db.models.deletion.CASCADE, related_name='approval', to='rule_engine.flowversion')),
            ],
            options={
                'constraints': [models.CheckConstraint(condition=models.Q(('definition_hash', ''), _negated=True), name='flowapproval_has_hash')],
            },
        ),
        # The foreign key needs a lock on the versions and the trigger one on the flows. Give up
        # rather than hold up a publication. Whoever publishes takes them in this order, so the
        # two cannot deadlock. Runs can start meanwhile. An open publication ends before the
        # trigger exists, so the next migration sees what it published.
        migrations.RunSQL(
            "SET LOCAL lock_timeout = '5s';"
            " LOCK TABLE rule_engine_flowversion IN SHARE ROW EXCLUSIVE MODE;"
            " LOCK TABLE rule_engine_flow IN SHARE ROW EXCLUSIVE MODE;",
            migrations.RunSQL.noop,
        ),
        migrations.RunSQL(RECORD_WHAT_GOES_LIVE, FORGET),
    ]
