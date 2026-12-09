import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ('example', '0005_glaze_and_doughnut'),
    ]

    operations = [
        migrations.CreateModel(
            name='Layer',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('name', models.CharField(max_length=64, verbose_name='name')),
                (
                    'below',
                    models.ForeignKey(
                        null=True,
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name='above',
                        to='example.layer',
                    ),
                ),
            ],
        ),
        migrations.CreateModel(
            name='ProxyLayer',
            fields=[],
            options={
                'proxy': True,
            },
            bases=('example.layer',),
        ),
    ]
