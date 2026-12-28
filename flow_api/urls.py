from django.urls import path

from . import authoring, graph, views

app_name = "flow"

urlpatterns = [
    path("catalog/", authoring.catalog, name="catalog"),
    path("validate/", authoring.validate, name="validate"),
    path("flows/", authoring.flows, name="flows"),
    path("flows/<slug:slug>/", authoring.flow_detail, name="flow_detail"),
    path("flows/<slug:slug>/draft/", authoring.save_draft, name="save_draft"),
    path("flows/<slug:slug>/submit/", authoring.submit, name="submit"),
    path("flows/<slug:slug>/diff/", authoring.diff, name="diff"),
    path("flows/<slug:slug>/approve/", authoring.approve, name="approve"),
    path("flows/<slug:slug>/reject/", authoring.reject, name="reject"),
    path("flows/<slug:slug>/publish/", authoring.publish, name="publish"),
    path("flows/<slug:slug>/disable/", authoring.disable, name="disable"),
    path("flows/<slug:slug>/enable/", authoring.enable, name="enable"),
    path("flows/<slug:slug>/restore/", authoring.restore, name="restore"),
    path("outbox/", authoring.outbox_messages, name="outbox"),
    path("outbox/<uuid:message_id>/requeue/", authoring.requeue_outbox, name="requeue_outbox"),
    path("runs/", authoring.runs, name="runs"),
    path("runs/<uuid:run_id>/steps/", authoring.run_steps, name="run_steps"),
    path("runs/<uuid:run_id>/graph/", graph.run_graph, name="run_graph"),
    path(
        "runs/<uuid:run_id>/graph/<str:step>/items/",
        graph.run_graph_items,
        name="run_graph_items",
    ),
    path("runs/<uuid:run_id>/trace/", authoring.run_trace, name="run_trace"),
    path("audit/runs/<uuid:run_id>/", views.get_run_trail, name="run_trail"),
    path("audit/changes/", views.list_changes, name="audit_changes"),
    path("traces/<str:trace_id>/", authoring.trace_runs, name="trace_runs"),
    path("flows/<slug:slug>/runs/", views.start_run, name="start_run"),
    path("runs/<uuid:run_id>/", views.get_run, name="get_run"),
    path("runs/<uuid:run_id>/cancel/", views.cancel_run, name="cancel_run"),
    path("runs/<uuid:run_id>/release-key/", views.release_key, name="release_key"),
    path("runs/<uuid:run_id>/signals/<str:name>/", views.send_signal, name="send_signal"),
]
