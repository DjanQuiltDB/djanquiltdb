import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ('example', '0004_note'),
    ]

    operations = [
        migrations.CreateModel(
            name='Glaze',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('code', models.CharField(max_length=32, null=True, verbose_name='code')),
            ],
            options={
                'unique_together': {('code',)},
            },
        ),
        migrations.CreateModel(
            name='Doughnut',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('name', models.CharField(max_length=64, verbose_name='name')),
                (
                    'glaze',
                    models.ForeignKey(null=True, on_delete=django.db.models.deletion.DO_NOTHING, to='example.glaze'),
                ),
            ],
        ),
    ]
