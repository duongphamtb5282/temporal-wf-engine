from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ('rule_engine', '0017_worker_build_id'),
    ]

    operations = [
        # Only the choices change, which the database does not know.
        migrations.AlterField(
            model_name='flowcontrolevent',
            name='action',
            field=models.CharField(choices=[('CANCEL', 'Cancel'), ('RELEASE', 'Release Key')], max_length=10),
        ),
    ]
