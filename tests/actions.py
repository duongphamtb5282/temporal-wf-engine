from pydantic import BaseModel

from flow_common.errors import ActionError, ErrorCategory
from flow_core.domain.semantics import steps
from flow_core.models import FlowSecret
from flow_integrations.registry import action, register_methods

CALLS: list = []


class ReserveIn(BaseModel):
    sku: str
    quantity: int


class ReserveOut(BaseModel):
    reservation_id: str


@action("test.reserve", input=ReserveIn, output=ReserveOut, errors=["OUT_OF_STOCK"])
def reserve(ctx, data):
    if data.sku == "none":
        raise ActionError("OUT_OF_STOCK", ErrorCategory.CONFLICT)
    CALLS.append(("reserve", data.sku))
    return ReserveOut(reservation_id=f"res-{data.sku}")


class ReleaseIn(BaseModel):
    reservation_id: str


@action("test.release", input=ReleaseIn)
def release(ctx, data):
    CALLS.append(("release", data.reservation_id))


@action("test.protected", permission="flows.admin")
def protected(ctx, data):
    return None


@action("test.slow", timeout_seconds=-1.0)
def slow(ctx, data):
    FlowSecret.objects.create(scope="acme", name="written-by-slow", ciphertext="x")


class WriteOut(BaseModel):
    name: str


@action("test.write", output=WriteOut)
def write(ctx, data):
    """Leaves a row, so that a test can see whether the action was rolled back."""
    CALLS.append(("write", ctx.step_key))
    return WriteOut(name=FlowSecret.objects.create(name=ctx.step_key, ciphertext="x").name)


@action("test.leak")
def leak(ctx, data):
    """Host code that uses the engine and does not handle its error."""
    steps.compute({"x": "1 / 0"}, {}, {})


class CountOut(BaseModel):
    rows: int


@action("test.count", output=CountOut)
def count(ctx, data):
    return CountOut(rows=FlowSecret.objects.filter(ciphertext="x").count())


@action("test.unwrite")
def unwrite(ctx, data):
    CALLS.append(("unwrite", ctx.step_key))


class Inventory:
    def check(self, data):
        CALLS.append(("check", data.sku))
        return ReserveOut(reservation_id=f"chk-{data.sku}")

    def hold(self, ctx, data):
        CALLS.append(("hold", ctx.step_key, data.sku))
        return ReserveOut(reservation_id=f"hold-{data.sku}")


register_methods(
    Inventory(),
    "inventory",
    {
        "check": {"input": ReserveIn, "output": ReserveOut},
        "hold": {"input": ReserveIn, "output": ReserveOut},
    },
)


@action("test.visit")
def visit(ctx, data):
    CALLS.append((ctx.step_key, ctx.run_pk))
