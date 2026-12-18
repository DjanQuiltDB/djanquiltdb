from django.db import migrations, models

import example.models


class Migration(migrations.Migration):
    dependencies = [
        ('example', '0007_unique_organization_id'),
    ]

    operations = [
        migrations.AlterField(
            model_name='organizationshard',
            name='slug',
            field=models.SlugField(default=example.models.slug_of_its_own),
        ),
        migrations.AddField(
            model_name='organizationshard',
            name='is_test_tenant',
            field=models.BooleanField(default=False),
        ),
        migrations.AddConstraint(
            model_name='organizationshard',
            constraint=models.UniqueConstraint(
                fields=('slug', 'is_test_tenant'), name='unique_organization_slug_per_environment'
            ),
        ),
    ]
