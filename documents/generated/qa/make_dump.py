"""Fills an empty database with rule-engine-core 0.1.0 (commit 078d3af) data, through its own service layer."""
import copy, os, collections
os.environ["DJANGO_SETTINGS_MODULE"]="tests.settings"
import django; django.setup()
from django.core.management import call_command
from rule_engine.engine import service
from rule_engine.engine.scheduler import run_until_idle
from rule_engine.models import *
from rule_engine.principal import Principal
from rule_engine.secrets import set_secret
from tests.fakes import FakeSender, json_response
from tests.test_sync_flows import ORDER
from tests.test_waiting import _approval
from tests.test_requests import _flow
call_command("migrate", verbosity=0)
P=Principal(kind="user",id="7",permissions=frozenset({"flows.run"}))
OP=Principal(kind="user",id="3",permissions=frozenset({"flows.run","rule_engine.operate"}))
def flow(slug,d,publish=True):
    f=service.create_flow("acme",slug,run_permission="flows.run"); v=service.create_draft(f,d)
    if publish: service.publish_version(v); f.refresh_from_db()
    return f
def start(slug,i,**k): return service.start_run("acme",slug,i,principal=P,**k)
set_secret("acme","shop-token","s3cret")
service.save_connector("acme","shop",base_url="https://shop.example.com",allowed_methods=["GET","POST","DELETE"],allowed_path_prefixes=["/api/"],auth_profiles={"default":{"type":"bearer","token_ref":"shop-token"}})
flow("order",ORDER); start("order",{"sku":"abc","quantity":2,"price":"10.50"},idempotency_key="finished-1")
v2=copy.deepcopy(ORDER); v2["steps"]["big"]["cases"][0]["when"]["value"]=50
f=Flow.objects.get(slug="order"); service.publish_version(service.create_draft(f,v2))          # archives version 1
flow("approval",_approval()); start("approval",{})
slow={"max_attempts":4,"initial_delay_seconds":1200,"max_delay_seconds":1200,"jitter":0}
flow("lookup",_flow(retry=slow)); FakeSender.push(json_response(503,{})); start("lookup",{"order_id":"o1"}); run_until_idle()
undo={"output":{},"start":"reserve","steps":{
 "reserve":{"type":"action","action":"test.reserve","with":{"sku":"abc","quantity":1},"next":"wait",
  "compensate":{"type":"request","connector":"shop","kind":"rest","method":"POST","path":"/api/release","retry":slow}},
 "wait":{"type":"await_signal","signal":"go","payload":{"fields":[]},"send_permission":"","next":"done"},
 "done":{"type":"end","outcome":"ok"}}}
flow("undoing",undo); r=start("undoing",{}); run_until_idle()
service.cancel_run("acme",r.pk,principal=OP,reason="test data"); FakeSender.push(json_response(503,{})); run_until_idle()
flow("draft-only",ORDER,publish=False)
flow("disabled",ORDER); Flow.objects.filter(slug="disabled").update(enabled=False)
start("lookup",{"order_id":"o2"})                                                            # stays pending
for r in FlowRun.objects.order_by("created_at"): print(r.flow.slug,r.status,r.current_step)
print(collections.Counter(FlowVersion.objects.values_list("status",flat=True)),"connectors",FlowConnector.objects.count(),"control",FlowControlEvent.objects.count())
