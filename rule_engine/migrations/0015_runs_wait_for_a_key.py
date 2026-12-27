from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ('rule_engine', '0014_one_holder_per_key'),
    ]

    operations = [
        # The new column needs a lock on the runs. Give up rather than hold up the flows.
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", migrations.RunSQL.noop),
        migrations.AddField(
            model_name='flowrun',
            name='key_position',
            field=models.IntegerField(blank=True, null=True),
        ),
        # Only the choices change, which the database does not know.
        migrations.AlterField(
            model_name='flowrun',
            name='key_state',
            field=models.CharField(blank=True, choices=[('', 'None'), ('HOLDING', 'Holding'), ('WAITING', 'Waiting')], db_default='', default='', max_length=7),
        ),
        migrations.AlterField(
            model_name='flowrun',
            name='status',
            field=models.CharField(choices=[('PENDING', 'Pending'), ('QUEUED', 'Queued'), ('RUNNING', 'Running'), ('WAITING', 'Waiting'), ('FORKED', 'Forked'), ('SUCCEEDED', 'Succeeded'), ('FAILED', 'Failed'), ('COMPENSATING', 'Compensating'), ('COMPENSATED', 'Compensated'), ('COMPENSATION_FAILED', 'Compensation Failed')], default='PENDING', max_length=20),
        ),
        migrations.AlterField(
            model_name='flowaudit',
            name='status',
            field=models.CharField(choices=[('PENDING', 'Pending'), ('QUEUED', 'Queued'), ('RUNNING', 'Running'), ('WAITING', 'Waiting'), ('FORKED', 'Forked'), ('SUCCEEDED', 'Succeeded'), ('FAILED', 'Failed'), ('COMPENSATING', 'Compensating'), ('COMPENSATED', 'Compensated'), ('COMPENSATION_FAILED', 'Compensation Failed')], max_length=20),
        ),
    ]
