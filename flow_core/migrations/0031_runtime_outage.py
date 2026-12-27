from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [("rule_engine", "0030_runtime_of_flows_and_runs")]

    operations = [
        migrations.CreateModel(
            name="RuntimeOutage",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("runtime", models.CharField(max_length=64)),
                ("started_at", models.DateTimeField()),
                ("ended_at", models.DateTimeField(blank=True, null=True)),
            ],
            options={
                "constraints": [
                    models.UniqueConstraint(
                        condition=models.Q(("ended_at__isnull", True)),
                        fields=("runtime",),
                        name="runtimeoutage_one_open",
                    )
                ],
            },
        ),
    ]
