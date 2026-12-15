from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ('example', '0006_layer'),
    ]

    operations = [
        migrations.AlterField(
            model_name='organizationshard',
            name='organization_id',
            field=models.PositiveSmallIntegerField(unique=True),
        ),
    ]
