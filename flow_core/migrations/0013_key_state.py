from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ('rule_engine', '0012_change_history'),
    ]

    operations = [
        # The new column needs a lock on the runs. Give up rather than hold up the flows.
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", migrations.RunSQL.noop),
        migrations.AddField(
            model_name='flowrun',
            name='key_state',
            field=models.CharField(blank=True, choices=[('', 'None'), ('HOLDING', 'Holding')], db_default='', default='', max_length=7),
        ),
    ]
