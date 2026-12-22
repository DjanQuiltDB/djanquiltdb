import uuid

from django.contrib.auth.models import AbstractBaseUser, BaseUserManager
from django.db import IntegrityError, models
from django.utils import timezone

from djanquiltdb import STATES, State
from djanquiltdb.decorators import (
    mirrored_model,
    public_model,
    shard_mapping_model,
    sharded_model,
    single_node_unsharded_model,
)
from djanquiltdb.models import BaseQuiltSession, BaseShard, MappingQuerySet

__all__ = [
    'Shard',
    'OrganizationShard',
    'SuperType',
    'Type',
    'Organization',
    'Suborganization',
    'CakeType',
    'ProxyCakeType',
    'Cake',
    'ProxyCake',
    'User',
    'MirroredUser',
    'ProxyMirroredUser',
    'DefaultUser',
    'Statement',
    'Report',
    'DetailedReport',
    'QuiltSession',
]


@mirrored_model()
class Shard(BaseShard):
    class Meta:
        app_label = 'example'


def slug_of_its_own():
    """
    Returns a slug that no other organization has, for the mapping objects that tests create without a slug.
    """
    return 'organization-{}'.format(uuid.uuid4().hex)


# mapping table
@mirrored_model()
@shard_mapping_model(
    mapping_field='organization_id', lookup_field=('slug', 'is_test_tenant'), lookup_defaults={'is_test_tenant': False}
)
class OrganizationShard(models.Model):
    shard = models.ForeignKey('example.Shard', on_delete=models.CASCADE)
    organization_id = models.PositiveSmallIntegerField(unique=True)
    state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)
    slug = models.SlugField(default=slug_of_its_own)
    # A production and a test organization may have the same slug.
    is_test_tenant = models.BooleanField(default=False)

    objects = MappingQuerySet.as_manager()

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=['slug', 'is_test_tenant'], name='unique_organization_slug_per_environment')
        ]


class SuperTypeManager(models.Manager):
    def get_by_natural_key(self, name):
        return self.get(name=name)


@public_model(allow_copy=False)
class SuperType(models.Model):
    name = models.CharField('name', max_length=100)

    objects = SuperTypeManager()

    def __str__(self):
        return self.name

    class Meta:
        app_label = 'example'
        unique_together = [['name']]

    def natural_key(self):
        return (self.name,)


@mirrored_model()
class Type(models.Model):
    name = models.CharField('name', max_length=100)
    super = models.ForeignKey('SuperType', on_delete=models.DO_NOTHING, verbose_name='super', null=True)

    class Meta:
        app_label = 'example'


# Lead sharded table
@sharded_model()
class Organization(models.Model):
    name = models.CharField('name', max_length=100)
    created_at = models.DateTimeField('created at', default=timezone.now)

    class Meta:
        app_label = 'example'

    def __str__(self):
        return self.name

    def get_all_descendants(self):
        result = []
        suborganizations = list(Suborganization.objects.filter(parent=self))
        for suborganization in suborganizations:
            suborganizations.extend(list(Suborganization.objects.filter(parent=suborganization.child)))
            result.append(suborganization.child)

        return result


@sharded_model()
class Note(models.Model):
    """
    A note about an organization. It refers to the organization without a database constraint and with
    on_delete=DO_NOTHING, as the event tables of django-pghistory refer to the rows that they describe, so Django's
    delete collector does not follow the relation, and DjanQuiltDB's simple collector does.
    """

    organization = models.ForeignKey('Organization', on_delete=models.DO_NOTHING, db_constraint=False, related_name='+')
    text = models.CharField('text', max_length=100)

    class Meta:
        app_label = 'example'


@sharded_model()
class Suborganization(models.Model):
    parent = models.ForeignKey(
        'Organization', verbose_name='organization', related_name='parent', on_delete=models.CASCADE
    )
    child = models.OneToOneField(
        'Organization', verbose_name='organization', related_name='children', on_delete=models.CASCADE
    )

    class Meta:
        app_label = 'example'


class CakeTypeManager(models.Manager):
    def get_by_natural_key(self, name):
        return self.get(name=name)


@public_model(allow_copy=True)
class CakeType(models.Model):
    name = models.CharField('name', max_length=128)

    objects = CakeTypeManager()

    class Meta:
        app_label = 'example'
        unique_together = [['name']]

    def natural_key(self):
        return (self.name,)

    def __str__(self):
        return self.name


@public_model(allow_copy=True)
class ProxyCakeType(CakeType):
    class Meta:
        proxy = True
        app_label = 'example'


class CoatingTypeManager(models.Manager):
    def get_by_natural_key(self, hash):
        return self.get(hash=hash)


@public_model(allow_copy=True)
class CoatingType(models.Model):
    hash = models.CharField('hash', max_length=40)
    type = models.ForeignKey('CakeType', on_delete=models.DO_NOTHING, verbose_name='type')
    super_type = models.ManyToManyField('SuperType', verbose_name='super type')

    objects = CoatingTypeManager()

    class Meta:
        app_label = 'example'
        unique_together = [['hash']]

    def natural_key(self):
        return (self.hash,)

    def __str__(self):
        return self.hash


class CakeQuerySet(models.QuerySet):
    def chocolate(self):
        return self.filter(name__icontains='chocolate')

    def delete(self, force=False):
        if not force:
            raise IntegrityError('Cannot delete a cake, you should eat it!')

        return super().delete()


class FilteredCakeManager(models.Manager):
    """
    Manager that always adds a default filter to the queryset.
    This mimics the behavior of SoftDeleteManager which adds deleted_at__isnull=True,
    ensuring that _has_filters() always returns True. This is necessary to reproduce
    the bug where Django's _remove_items() creates a queryset with _db set to ShardOptions.
    """

    def get_queryset(self):
        # Add a filter that's always true but ensures _has_filters() returns True
        # This replicates the behavior of SoftDeleteManager which adds deleted_at__isnull=True
        # We use CakeQuerySet to preserve the custom methods like chocolate() and delete()
        return CakeQuerySet(self.model, using=self._db).filter(name__isnull=False)


@sharded_model()
class Cake(models.Model):
    name = models.CharField('name', max_length=128)
    type = models.ForeignKey('CakeType', on_delete=models.DO_NOTHING, verbose_name='type', null=True)
    coating_type = models.ForeignKey('CoatingType', on_delete=models.DO_NOTHING, verbose_name='Coating Type', null=True)

    objects = FilteredCakeManager.from_queryset(CakeQuerySet)()

    class Meta:
        app_label = 'example'

    def __str__(self):
        return self.name


@sharded_model()
class ProxyCake(Cake):
    class Meta:
        proxy = True
        app_label = 'example'


class UserManager(BaseUserManager):
    def _create_user(self, email, password, is_staff, **extra_fields):
        """
        Creates and saves a User with the given username, email and password.
        """
        now = timezone.now()
        if not email:
            raise ValueError('The given email must be set')
        email = self.normalize_email(email)
        user = self.model(email=email, is_staff=is_staff, is_active=True, created_at=now, **extra_fields)
        user.set_password(password)
        user.save(using=self._db)
        return user

    def create_user(self, email, password=None, **extra_fields):
        return self._create_user(email, password, False, **extra_fields)

    def create_superuser(self, email, password, **extra_fields):
        return self._create_user(email, password, True, **extra_fields)


class AbstractUser(AbstractBaseUser):
    name = models.CharField('name', max_length=100)
    email = models.EmailField('email address', unique=True)

    created_at = models.DateTimeField('date joined', default=timezone.now)
    is_staff = models.BooleanField(
        'staff status', default=False, help_text='Designates whether the user can log into this admin site.'
    )
    is_active = models.BooleanField(
        'active',
        default=True,
        help_text='Designates whether this user should be treated as active. '
        'Unselect this instead of deleting accounts.',
    )

    USERNAME_FIELD = 'email'

    objects = UserManager()

    class Meta:
        abstract = True

    def __str__(self):
        return self.name

    def get_full_name(self):
        return self.name

    def get_short_name(self):
        return self.name


@sharded_model()
class User(AbstractUser):
    organization = models.ForeignKey('Organization', verbose_name='organization', null=True, on_delete=models.SET_NULL)
    type = models.ForeignKey('Type', on_delete=models.DO_NOTHING, verbose_name='type', null=True)
    cake = models.ManyToManyField('Cake', verbose_name='cakes')

    USERNAME_FIELD = 'email'

    objects = UserManager()

    class Meta:
        app_label = 'example'

    def get_organization_name(self):
        """For testing purposes, we do a new query here to get the organization name"""
        return Organization.objects.get(id=self.organization_id).name


@mirrored_model()
class MirroredUser(AbstractUser):
    type = models.ManyToManyField('Type', verbose_name='type')

    class Meta:
        app_label = 'example'


@mirrored_model()
class ProxyMirroredUser(MirroredUser):
    class Meta:
        proxy = True
        app_label = 'example'


@single_node_unsharded_model(node='default')
class DefaultUser(AbstractUser):
    """User on the default node only, neither sharded nor mirrored. Used for the `createsuperuser` test"""

    class Meta:
        app_label = 'example'


@sharded_model()
class Statement(models.Model):
    content = models.CharField('content', max_length=300)
    user = models.ForeignKey('User', verbose_name='user', on_delete=models.CASCADE)
    type = models.ManyToManyField('Type', verbose_name='types')
    offset = models.PositiveIntegerField('offset', blank=True, null=True)  # Field name is a postgres reserved word

    class Meta:
        app_label = 'example'

    def __str__(self):
        return '{}: {}'.format(self.user.name, self.content)


@sharded_model()
class Report(models.Model):
    """Multi-table inheritance parent. Its child lives in a table of its own, linked by a parent link."""

    organization = models.ForeignKey('Organization', verbose_name='organization', on_delete=models.CASCADE)
    title = models.CharField('title', max_length=100)

    class Meta:
        app_label = 'example'

    def __str__(self):
        return self.title


@sharded_model()
class DetailedReport(Report):
    """
    Multi-table inheritance child. Its table has no `id` column: the primary key is the `report_ptr_id`
    parent link.
    """

    detail = models.TextField('detail')

    class Meta:
        app_label = 'example'


@single_node_unsharded_model(node='default')
class Unrelated(models.Model):
    """Model on the default node only"""

    name = models.CharField('name', max_length=64)

    class Meta:
        app_label = 'example'


@sharded_model()
class QuiltSession(BaseQuiltSession):
    """Sharded session model for testing session backend"""

    class Meta:
        app_label = 'example'


class FlavourManager(models.Manager):
    def get_by_natural_key(self, id):
        return self.get(id=id)


@public_model(allow_copy=True)
class Flavour(models.Model):
    """
    A public model whose primary key is a UUID that the model generates, and which is also its natural key, so a copy on
    another node has to keep it. Its timestamps are set when a row is saved, so a copy on another node has to keep those
    too.
    """

    id = models.UUIDField(primary_key=True, default=uuid.uuid4)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    objects = FlavourManager()

    class Meta:
        app_label = 'example'
        unique_together = [['id']]

    def natural_key(self):
        return (self.id,)


class SprinkleManager(models.Manager):
    def get_by_natural_key(self, code):
        return self.get(code=code)


@public_model(allow_copy=True)
class Sprinkle(models.Model):
    """A public model whose primary key is not named id."""

    code = models.CharField('code', max_length=32, primary_key=True)

    objects = SprinkleManager()

    class Meta:
        app_label = 'example'
        unique_together = [['code']]

    def natural_key(self):
        return (self.code,)


@sharded_model()
class Pudding(models.Model):
    """A sharded model with foreign keys to the public models whose primary key is not an auto-increment id."""

    name = models.CharField('name', max_length=64)
    flavour = models.ForeignKey('Flavour', on_delete=models.DO_NOTHING, null=True)
    sprinkle = models.ForeignKey('Sprinkle', on_delete=models.DO_NOTHING, null=True)

    class Meta:
        app_label = 'example'


class GlazeManager(models.Manager):
    def get_by_natural_key(self, code):
        return self.get(code=code)


@public_model(allow_copy=True)
class Glaze(models.Model):
    """A public model whose natural key is one field that can be NULL."""

    code = models.CharField('code', max_length=32, null=True)

    objects = GlazeManager()

    class Meta:
        app_label = 'example'
        unique_together = [['code']]

    def natural_key(self):
        return (self.code,)


@sharded_model()
class Doughnut(models.Model):
    """A sharded model with a foreign key to Glaze."""

    name = models.CharField('name', max_length=64)
    glaze = models.ForeignKey('Glaze', on_delete=models.DO_NOTHING, null=True)

    class Meta:
        app_label = 'example'


@sharded_model()
class Layer(models.Model):
    """A sharded model with a foreign key to itself, so that two rows can refer to each other."""

    name = models.CharField('name', max_length=64)
    below = models.ForeignKey('self', on_delete=models.CASCADE, null=True, related_name='above')

    class Meta:
        app_label = 'example'


@sharded_model()
class ProxyLayer(Layer):
    class Meta:
        proxy = True
        app_label = 'example'
