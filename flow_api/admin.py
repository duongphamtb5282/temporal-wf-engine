from django import forms
from django.contrib import admin

from flow_common import conf
from flow_common.principal import Principal
from flow_core import models
from flow_core.execution import service


def _principal(request) -> Principal:
    return Principal(kind="user", id=str(request.user.pk))


def _saved_as(obj, stored) -> None:
    """The service made the row. The admin goes on with ``obj``, so it must know that."""
    obj.pk = stored.pk
    obj._state.adding = False


class RecordedAdmin(admin.ModelAdmin):
    """Every change goes through the service, which records it. The audit names flows and
    versions, so they are not deleted here."""

    def has_delete_permission(self, request, obj=None):
        return False


class FlowForm(forms.ModelForm):
    def clean_runtime(self):
        """The service refuses the same, but a form can say why."""
        runtime = self.cleaned_data["runtime"]
        reasons = service.why_not_on(self.instance, runtime)
        if reasons:
            raise forms.ValidationError(reasons)
        return runtime


@admin.register(models.Flow)
class FlowAdmin(RecordedAdmin):
    form = FlowForm
    list_display = ("scope", "slug", "enabled", "active_version")
    # Publishing a version makes it active.
    readonly_fields = ("active_version",)

    def get_readonly_fields(self, request, obj=None):
        """Runs and callers know a flow by its scope and slug, so these stay."""
        return self.readonly_fields if obj is None else (*self.readonly_fields, "scope", "slug")

    def get_exclude(self, request, obj=None):
        """A flow is made on ``postgres``. Without another runtime there is nothing to choose,
        unless the flow still has one that is gone."""
        if obj is None or (obj.runtime == conf.POSTGRES_RUNTIME and not conf.runtimes()):
            return ("runtime",)
        return None

    def save_model(self, request, obj, form, change):
        principal = _principal(request)
        values = {name: form.cleaned_data[name] for name in form.changed_data}
        enabled = values.pop("enabled", None)
        if change:
            service.save_settings(obj, **values, principal=principal)
        else:
            created = service.create_flow(
                obj.scope,
                obj.slug,
                name=obj.name,
                description=obj.description,
                run_permission=obj.run_permission,
                principal=principal,
            )
            _saved_as(obj, created)
        if enabled is not None:
            service.set_enabled(obj, enabled, principal=principal)


@admin.register(models.FlowVersion)
class FlowVersionAdmin(RecordedAdmin):
    """Drafts can be written here. Submitting and publishing set everything else."""

    list_display = ("flow", "number", "status", "contract_major")
    readonly_fields = (
        "number",
        "status",
        "contract_major",
        "requires_async",
        "definition_hash",
        "manifest",
        "published_at",
        "semantics_version",
        "submitted_by_kind",
        "submitted_by_id",
        "submitted_at",
    )

    def has_change_permission(self, request, obj=None):
        is_open = obj is None or obj.status in models.OPEN_VERSION_STATUSES
        return is_open and super().has_change_permission(request, obj)

    def get_readonly_fields(self, request, obj=None):
        return self.readonly_fields if obj is None else (*self.readonly_fields, "flow")

    def save_model(self, request, obj, form, change):
        principal = _principal(request)
        if change:
            service.edit_draft(obj, obj.definition, obj.layout, principal=principal)
        else:
            created = service.create_draft(
                obj.flow, obj.definition, obj.layout, principal=principal
            )
            obj.number = created.number
            _saved_as(obj, created)


@admin.register(models.FlowConnector)
class FlowConnectorAdmin(admin.ModelAdmin):
    list_display = ("scope", "name", "base_url", "enabled")


@admin.register(models.FlowSecret)
class FlowSecretAdmin(admin.ModelAdmin):
    """Secrets are write-only: the ciphertext is never shown. Use ``set_secret`` to write."""

    list_display = ("scope", "name", "rotated_at")
    exclude = ("ciphertext",)
    readonly_fields = ("name", "scope")

    def has_add_permission(self, request):
        return False


@admin.register(models.FlowRun)
class FlowRunAdmin(admin.ModelAdmin):
    list_display = ("pk", "flow", "status", "outcome", "error_code", "created_at")
    list_filter = ("status", "needs_attention", "key_state")
    exclude = ("input", "vars", "output")
    readonly_fields = (
        "semantics_version",
        "key_state",
        "key_position",
        "runtime",
        "runtime_run_id",
        "runtime_ack_at",
        "cancel_ack_at",
        "runtime_queued_at",
    )
