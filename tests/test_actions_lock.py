"""A changed action is noticed (AD-38), and one that is still needed is not removed."""

import importlib.util
import json
import os
import subprocess
import sys
import weakref
from itertools import count
from pathlib import Path

import pytest
from django.core.management import CommandError, call_command

from flow_core.authoring import usage
from flow_core.execution import service
from flow_core.models import FlowRun, FlowVersion, RunStatus, VersionStatus
from flow_integrations import registry

from .flows import with_declared_undo
from .second_person import publish

ROOT = Path(__file__).resolve().parent.parent

HOST = '''
from functools import wraps

from pydantic import BaseModel, Field

from flow_integrations.registry import action, register_methods


class Line(BaseModel):
    sku: str


class QuoteIn(BaseModel):
    """What to price."""

    title: str
    line: Line
    quantity: int = 1
    tags: set[str] = {"alpha", "beta", "gamma", "delta"}


class QuoteOut(BaseModel):
    price: int


def logged(func):
    @wraps(func)
    def wrapper(*args):
        return func(*args)

    return wrapper


@action("pricing.quote", input=QuoteIn, output=QuoteOut)
@logged
def quote(ctx, data):
    return QuoteOut(price=data.quantity * 2)


class Stock:
    def check(self, data):
        return QuoteOut(price=11)

    def hold(self, ctx, data):
        return QuoteOut(price=22)


register_methods(
    Stock(),
    "stock",
    {name: {"input": QuoteIn, "output": QuoteOut} for name in ("check", "hold")},
)
'''
EXTRA = '\n\n@action("pricing.extra")\ndef extra(ctx, data):\n    return None\n'


def _models_message(name, models):
    return (
        f"{name}: its {models} changed. Open runs would get the changed action. Keep the old one, "
        f"and register the changed one under a new name, such as one that ends in .v2."
    )


def _source_message(name):
    return (
        f"{name}: only its source changed. If it still means the same, update the file. If not, "
        f"keep the old action and register the changed one under a new name."
    )


def _changed(source, *replacements):
    for old, new in replacements:
        assert source.count(old) == 1, old
        source = source.replace(old, new)
    return source


@pytest.fixture
def deploy(tmp_path, monkeypatch):
    """Replace all registered actions by those of a host module with this source."""
    numbers = count()

    def use(source):
        monkeypatch.setattr(registry, "_REGISTRY", {})
        path = tmp_path / f"host_{next(numbers)}.py"
        path.write_text(source)
        spec = importlib.util.spec_from_file_location(path.stem, path)
        spec.loader.exec_module(importlib.util.module_from_spec(spec))

    return use


@pytest.fixture
def lock(tmp_path):
    return tmp_path / "actions.lock"


@pytest.fixture
def run_lock(lock, capsys):
    def run(*options):
        call_command("rule_engine_actions_lock", str(lock), *options)
        return capsys.readouterr().out

    return run


@pytest.fixture
def check_fails(run_lock):
    """Check mode fails, and says exactly this about the actions."""

    def check(*messages):
        with pytest.raises(CommandError) as caught:
            run_lock("--check")
        first, *lines = str(caught.value).splitlines()
        assert first.endswith("does not match the registered actions:")
        assert lines[:-1] == [f"- {message}" for message in messages]
        assert lines[-1].startswith("To update the file, run: manage.py rule_engine_actions_lock ")
        assert caught.value.returncode == 1

    return check


# ----------------------------------------------------------------------------- the file


def test_file_is_sorted_and_has_one_line_per_hash(deploy, run_lock, lock):
    deploy(HOST)

    output = run_lock()

    text = lock.read_text()
    locked = json.loads(text)
    assert output == f"Wrote 3 action(s) to {lock}.\n"
    assert list(locked) == ["pricing.quote", "stock.check", "stock.hold"]
    assert {tuple(hashes) for hashes in locked.values()} == {("input", "output", "source")}
    assert text == json.dumps(locked, indent=2) + "\n"
    assert run_lock("--check") == f"{lock} matches the 3 registered action(s).\n"


def test_path_defaults_to_the_current_folder(deploy, tmp_path, monkeypatch):
    deploy(HOST)
    monkeypatch.chdir(tmp_path)

    call_command("rule_engine_actions_lock")

    assert list(json.loads((tmp_path / "actions.lock").read_text())) == [
        "pricing.quote",
        "stock.check",
        "stock.hold",
    ]


@pytest.fixture
def run_process(tmp_path):
    """Run the command for a host with this source in a new process with this hash seed."""
    (tmp_path / "host_settings.py").write_text(
        'from tests.settings import *  # noqa\nRULE_ENGINE_ACTION_MODULES = ["host_actions"]\n'
    )

    def run(source, seed, *arguments):
        (tmp_path / "host_actions.py").write_text(source)
        result = subprocess.run(
            [sys.executable, "-m", "django", "rule_engine_actions_lock", *arguments],
            env={
                **os.environ,
                "PYTHONHASHSEED": seed,
                "PYTHONPATH": f"{tmp_path}{os.pathsep}{ROOT}",
                "DJANGO_SETTINGS_MODULE": "host_settings",
            },
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, result.stderr

    return run


NESTED_SETS = """
from dataclasses import dataclass, field


class Options(BaseModel):
    channels: set[str] = {"mail", "push", "sms", "fax", "post"}


@dataclass
class Colours:
    names: frozenset[str] = frozenset({"red", "green", "blue", "black", "white"})


class Nested(BaseModel):
    plain: set[str] = {"a", "b", "c", "d", "e"}
    options: Options = Options()
    colours: Colours = Colours()
    pair: tuple[frozenset[str], ...] = (frozenset({"a", "b", "c", "d", "e"}),)
    by_name: dict[str, set[str]] = {"x": {"a", "b", "c", "d", "e"}}
    several: list[Options] = [Options()]
    factory: list[str] = Field(default_factory=lambda: ["a"])


@action("nested.sets", input=Nested, output=Nested)
def nested(ctx, data):
    return data
"""


def test_file_is_identical_in_another_process(run_process, tmp_path):
    source = HOST + NESTED_SETS

    for seed in ("1", "2", "3"):
        run_process(source, seed, f"{seed}.lock")
    run_process(source, "4", "1.lock", "--check")

    first = (tmp_path / "1.lock").read_bytes()
    assert len(json.loads(first)) == 4
    assert (tmp_path / "2.lock").read_bytes() == first
    assert (tmp_path / "3.lock").read_bytes() == first


def test_deeply_shared_models_take_no_time(run_process, tmp_path):
    """Each level is used twice, so expanding every use would take 2 ** 40 steps."""
    levels = ["class L0(BaseModel):\n    x: int\n"] + [
        f"class L{n}(BaseModel):\n    a: L{n - 1}\n    b: L{n - 1}\n" for n in range(1, 41)
    ]
    extra = '@action("deep.model", input=L40)\ndef deep(ctx, data):\n    return None\n'

    run_process("\n\n".join([HOST, *levels, extra]), "1", "deep.lock")

    assert "deep.model" in json.loads((tmp_path / "deep.lock").read_text())


# ----------------------------------------------------------------------------- models


@pytest.mark.parametrize(
    ("_case", "replacement", "models"),
    [
        ("input_field_added", ("    line: Line\n", "    line: Line\n    x: int\n"), "input model"),
        ("input_field_removed", ("    title: str\n", ""), "input model"),
        ("input_field_type", ("title: str", "title: int"), "input model"),
        ("input_default", ("quantity: int = 1", "quantity: int = 2"), "input model"),
        ("input_became_required", ("quantity: int = 1", "quantity: int"), "input model"),
        ("input_limit", ("title: str", "title: str = Field(max_length=5)"), "input model"),
        ("nested_field", ("sku: str", "sku: int"), "input model"),
        ("output_field_added", ("price: int\n", "price: int\n    tax: int = 0\n"), "output model"),
        ("output_field_type", ("price: int\n", "price: str\n"), "output model"),
        ("output_default", ("price: int\n", "price: int = 3\n"), "output model"),
    ],
)
def test_changed_model_fails_and_cannot_be_locked_under_the_same_name(
    deploy, run_lock, check_fails, lock, _case, replacement, models
):
    deploy(HOST)
    run_lock()
    before = lock.read_bytes()
    deploy(_changed(HOST, replacement))
    messages = [
        _models_message(name, models) for name in ("pricing.quote", "stock.check", "stock.hold")
    ]

    check_fails(*messages)
    with pytest.raises(CommandError) as caught:
        run_lock()

    assert str(caught.value).splitlines() == [
        f"{lock} was not changed:",
        *[f"- {message}" for message in messages],
        "If no published version ever used such an action, remove its entry from the file first.",
    ]
    assert lock.read_bytes() == before


@pytest.mark.parametrize("arguments", [(), ("--check",)])
@pytest.mark.parametrize("content", [b"\xff", None], ids=["not_text", "folder"])
def test_file_that_cannot_be_read_is_named(deploy, run_lock, lock, content, arguments):
    deploy(HOST)
    if content is None:
        lock.mkdir()
    else:
        lock.write_bytes(content)

    with pytest.raises(CommandError, match=f"^{lock} cannot be read: "):
        run_lock(*arguments)


def test_file_that_cannot_be_written_is_named(deploy, tmp_path):
    deploy(HOST)
    lock = tmp_path / "missing" / "actions.lock"

    with pytest.raises(CommandError, match=f"^{lock} cannot be written: "):
        call_command("rule_engine_actions_lock", str(lock))


def test_both_models_are_named_when_both_changed(deploy, run_lock, check_fails):
    deploy(HOST)
    run_lock()
    deploy(
        _changed(
            HOST,
            ("sku: str", "sku: int"),
            ("price: int\n", "price: str\n"),
            ("data.quantity * 2", "str(data.quantity)"),
        )
    )

    check_fails(
        *[
            _models_message(name, "input model and output model")
            for name in ("pricing.quote", "stock.check", "stock.hold")
        ]
    )


def test_entry_that_was_removed_by_hand_is_locked_again(deploy, run_lock, lock):
    deploy(HOST)
    run_lock()
    deploy(_changed(HOST, ("sku: str", "sku: int")))
    lock.write_text("{}\n")

    run_lock()

    assert run_lock("--check") == f"{lock} matches the 3 registered action(s).\n"


@pytest.mark.parametrize(
    ("_case", "replacements"),
    [
        ("docstring", [('"""What to price."""', '"""The thing\n    to price."""')]),
        (
            "order_of_fields",
            [("    title: str\n    line: Line\n", "    line: Line\n    title: str\n")],
        ),
        ("nested_class_name", [("class Line(", "class Item("), ("line: Line", "line: Item")]),
        ("described_field", [("title: str", 'title: str = Field(description="Shown")')]),
    ],
)
def test_change_that_no_flow_can_notice_is_no_model_change(
    deploy, run_lock, lock, _case, replacements
):
    deploy(HOST)
    run_lock()

    deploy(_changed(HOST, *replacements))

    assert run_lock("--check") == f"{lock} matches the 3 registered action(s).\n"


def test_field_may_have_the_name_of_a_schema_keyword(deploy, run_lock, check_fails):
    """``title`` is an annotation of a schema, and also a field here."""
    deploy(HOST)
    run_lock()

    deploy(_changed(HOST, ("title: str", "description: str")))

    check_fails(
        *[
            _models_message(name, "input model")
            for name in ("pricing.quote", "stock.check", "stock.hold")
        ]
    )


def test_model_may_contain_itself(deploy, run_lock, check_fails):
    source = _changed(HOST, ("    sku: str\n", '    sku: str\n    parts: "list[Line]" = []\n'))
    deploy(source)
    run_lock()
    run_lock("--check")

    deploy(_changed(source, ("sku: str", "sku: int")))

    check_fails(
        *[
            _models_message(name, "input model")
            for name in ("pricing.quote", "stock.check", "stock.hold")
        ]
    )


MODEL = """
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import timedelta, timezone
from decimal import Decimal
from enum import Enum
from fractions import Fraction
from ipaddress import IPv4Address, IPv6Address
from typing import Annotated, Any, Literal, Union
from zoneinfo import ZoneInfo

from pydantic import (
    AfterValidator, AliasChoices, AliasPath, BaseModel, BeforeValidator, ConfigDict, Field,
    Secret, SecretBytes, SecretStr, StringConstraints, computed_field, field_serializer,
    field_validator,
)

from flow_integrations.registry import action


{model}


@action("one.action", {side}=M)
def one(ctx, data):
    return None
"""


def _model(*lines, config=""):
    settings = [f"model_config = ConfigDict({config})"] if config else []
    return "\n    ".join(["class M(BaseModel):", *settings, *lines])


def _around(nested, *lines):
    return nested + "\n\n\n" + _model(*lines)


def _inner(*lines, config="", name="Inner"):
    return _model(*lines, config=config).replace("class M(", f"class {name}(")


def _field(options):
    return _model(f"x: str = Field({options})")


def _choice(first="First", second="Second", *, tag="b", union="First, Second"):
    return _around(
        _inner('kind: Literal["a"]', name=first)
        + "\n\n\n"
        + _inner(f'kind: Literal["{tag}"]', name=second),
        f'x: Annotated[Union[{union}], Field(discriminator="kind")]',
    )


COMPUTED = ("@computed_field", "@property", "def total(self) -> int:", "    return 1")
SERIALIZER = ('@field_serializer("x")', "def dump_x(self, value):", '    return "!"')
VALIDATOR = (
    '@field_validator("x")',
    "@classmethod",
    "def check_x(cls, value):",
    "    return value",
)
PLAIN = _model("x: str")


def _limit(kind, limit, *, before=""):
    """Pydantic checks such a limit in Python, because the type has no check of its own."""
    return _model(f"x: Annotated[{kind}, {before}Field({limit})]")


LIMITS = [
    ("union", "gt=0", "gt=100", "int | float", ""),
    ("union_or_equal", "gt=0", "ge=0", "int | float", ""),
    ("union_length", "max_length=10", "max_length=100", "str | bytes", ""),
    ("union_digits", "max_digits=4", "max_digits=5", "int | Decimal", ""),
    ("after_a_validator", "max_length=5", "max_length=50", "str", "AfterValidator(str), "),
    ("before_a_validator", "gt=0", "gt=100", "int", "BeforeValidator(int), "),
    ("sequence", "min_length=1", "min_length=3", "Sequence[int]", ""),
]
# Values of a default whose texts are the same, or are hidden.
LOOK_ALIKE = [
    ("pattern_flags", 're.compile("a")', 're.compile("a", re.I)'),
    ("secret_text", 'SecretStr("a")', 'SecretStr("b")'),
    ("secret_bytes", 'SecretBytes(b"a")', 'SecretBytes(b"b")'),
    ("secret_number", "Secret(1)", "Secret(2)"),
    ("zone", 'ZoneInfo("UTC")', 'ZoneInfo("Asia/Tokyo")'),
    ("offset", "timezone(timedelta(hours=1))", "timezone(timedelta(hours=2))"),
    ("class", "int", "str"),
    ("tuple", "[1]", "(1,)"),
    ("bytes", "[97]", 'b"a"'),
    ("frozen_set", "{1}", "frozenset({1})"),
    ("fraction", 'Decimal("1")', "Fraction(1)"),
]
ACCEPTED = [
    *[
        (f"default_{case}", _model(f"x: Any = {old}"), _model(f"x: Any = {new}"))
        for case, old, new in LOOK_ALIKE
    ],
    ("pattern", _field('pattern="^a"'), _field('pattern="^b"')),
    ("flags", _field('pattern=re.compile("^a")'), _field('pattern=re.compile("^a", re.I)')),
    (
        "flags_of_constraints",
        _model('x: Annotated[str, StringConstraints(pattern=re.compile("^a"))]'),
        _model('x: Annotated[str, StringConstraints(pattern=re.compile("^a", re.I))]'),
    ),
    *[
        (f"limit_{case}", _limit(kind, old, before=code), _limit(kind, new, before=code))
        for case, old, new, kind, code in LIMITS
    ],
    ("strict_model", PLAIN, _model("x: str", config="strict=True")),
    ("strict_field", _field(""), _field("strict=True")),
    ("strip", PLAIN, _model("x: str", config="str_strip_whitespace=True")),
    ("lower", PLAIN, _model("x: str", config="str_to_lower=True")),
    ("shortest", PLAIN, _model("x: str", config="str_min_length=2")),
    ("numbers_to_text", PLAIN, _model("x: str", config="coerce_numbers_to_str=True")),
    ("extra", PLAIN, _model("x: str", config='extra="allow"')),
    ("infinity", _model("x: float"), _model("x: float", config="allow_inf_nan=False")),
    (
        "by_name",
        _model('x: str = Field(alias="y")'),
        _model('x: str = Field(alias="y")', config="populate_by_name=True"),
    ),
    (
        "alias_choice",
        _field('validation_alias=AliasChoices("a", "b")'),
        _field('validation_alias=AliasChoices("a")'),
    ),
    (
        "alias_path",
        _field('validation_alias=AliasPath("a", 0)'),
        _field('validation_alias=AliasPath("a", 1)'),
    ),
    (
        "strict_nested_model",
        _around(_inner("y: int"), "x: Inner"),
        _around(_inner("y: int", config="strict=True"), "x: Inner"),
    ),
    (
        "strict_model_used_twice",
        _around(_inner("y: int"), "x: Inner", "z: Inner"),
        _around(_inner("y: int", config="strict=True"), "x: Inner", "z: Inner"),
    ),
    ("order_of_list_default", _model("x: list[int] = [1, 2]"), _model("x: list[int] = [2, 1]")),
    (
        "list_in_nested_default",
        _around(_inner("y: list[int]"), "x: Inner = Inner(y=[1, 2])"),
        _around(_inner("y: list[int]"), "x: Inner = Inner(y=[2, 1])"),
    ),
    (
        "set_in_nested_default",
        _around(_inner("y: set[int]"), "x: Inner = Inner(y={1, 2})"),
        _around(_inner("y: set[int]"), "x: Inner = Inner(y={1, 3})"),
    ),
    (
        "extra_value_in_nested_default",
        _around(_inner(config='extra="allow"'), "x: Inner = Inner(y=1)"),
        _around(_inner(config='extra="allow"'), "x: Inner = Inner(y=2)"),
    ),
    (
        "dataclass_default",
        _around("@dataclass\nclass Inner:\n    y: int", "x: Inner = Inner(1)"),
        _around("@dataclass\nclass Inner:\n    y: int", "x: Inner = Inner(2)"),
    ),
    (
        "enum_value",
        _around('class Inner(Enum):\n    A = "a"', "x: Inner"),
        _around('class Inner(Enum):\n    A = "b"', "x: Inner"),
    ),
    ("bytes_default", _model('x: bytes = b"\\xff"'), _model('x: bytes = b"\\xfe"')),
    ("special_type", _model("x: IPv4Address"), _model("x: IPv6Address")),
    ("literal", _model('x: Literal["title"]'), _model('x: Literal["description"]')),
    (
        "default_with_schema_words",
        _model('x: dict = {"type": "a", "ref": "b"}'),
        _model('x: dict = {"type": "a", "ref": "c"}'),
    ),
    ("tag", _choice(), _choice(tag="c")),
    ("validator_added", PLAIN, _model("x: str", *VALIDATOR)),
    ("no_json_schema", _model("x: Callable"), _model("x: Callable", "y: int")),
]
DUMPED = [
    ("computed_field", PLAIN, _model("x: str", *COMPUTED)),
    ("excluded", _field(""), _field("exclude=True")),
    ("serializer_added", PLAIN, _model("x: str", *SERIALIZER)),
    (
        "dumps_by_alias",
        _field('alias="y"'),
        _model('x: str = Field(alias="y")', config="serialize_by_alias=True"),
    ),
    (
        "alias_that_is_dumped",
        _model('x: str = Field(serialization_alias="p")', config="serialize_by_alias=True"),
        _model('x: str = Field(serialization_alias="q")', config="serialize_by_alias=True"),
    ),
    (
        "alias_that_a_nested_model_dumps",
        _around(
            _inner('y: str = Field(serialization_alias="p")', config="serialize_by_alias=True"),
            "x: Inner",
        ),
        _around(
            _inner('y: str = Field(serialization_alias="q")', config="serialize_by_alias=True"),
            "x: Inner",
        ),
    ),
    ("bytes_format", _model("x: bytes"), _model("x: bytes", config='ser_json_bytes="hex"')),
]


@pytest.mark.parametrize(
    ("_case", "side", "before", "after"),
    [(case, "input", *models) for case, *models in ACCEPTED]
    + [(case, "output", *models) for case, *models in DUMPED],
)
def test_change_of_what_a_model_accepts_or_dumps_is_a_model_change(
    deploy, run_lock, check_fails, _case, side, before, after
):
    deploy(MODEL.format(model=before, side=side))
    run_lock()
    run_lock("--check")

    deploy(MODEL.format(model=after, side=side))

    check_fails(_models_message("one.action", f"{side} model"))


NAMED = _around(_inner("y: int"), "x: Inner = Field(default_factory=Inner)", "z: Inner")


@pytest.mark.parametrize(
    ("_case", "before", "after"),
    [
        ("classes_of_a_choice", _choice(), _choice("One", "Two", union="One, Two")),
        ("class_that_is_used_twice", NAMED, NAMED.replace("Inner", "Other")),
        ("title", PLAIN, _model("x: str", config='title="Shown"')),
        ("title_of_a_field", _field(""), _field('title="Shown", examples=["a"]')),
        ("hidden_input_in_errors", PLAIN, _model("x: str", config="hide_input_in_errors=True")),
        ("frozen", PLAIN, _model("x: str", config="frozen=True")),
        (
            "order_of_computed_fields",
            _model(*COMPUTED, *[line.replace("total", "other") for line in COMPUTED]),
            _model(*[line.replace("total", "other") for line in COMPUTED], *COMPUTED),
        ),
        (
            "name_of_a_validator",
            _model("x: str", *VALIDATOR),
            _model("x: str", *[line.replace("check_x", "look_at_x") for line in VALIDATOR]),
        ),
    ],
)
@pytest.mark.parametrize("side", ["input", "output"])
def test_name_or_order_is_no_model_change(deploy, run_lock, lock, side, _case, before, after):
    assert before != after
    deploy(MODEL.format(model=before, side=side))
    run_lock()

    deploy(MODEL.format(model=after, side=side))

    assert run_lock("--check") == f"{lock} matches the 1 registered action(s).\n"


def test_model_that_is_built_on_first_use_is_locked(deploy, run_lock, check_fails):
    before = _model("x: str", config="defer_build=True")
    deploy(MODEL.format(model=before, side="input"))
    run_lock()
    run_lock("--check")

    deploy(MODEL.format(model=before.replace("str", "int"), side="input"))

    check_fails(_models_message("one.action", "input model"))


def test_model_that_cannot_be_built_is_named(deploy, run_lock, lock):
    deploy(MODEL.format(model=_model('x: "Missing"'), side="input"))

    with pytest.raises(CommandError, match="^A model of action one.action cannot be read: "):
        run_lock()

    assert lock.exists() is False


# ----------------------------------------------------------------------------- source


@pytest.mark.parametrize(
    ("_case", "replacement", "name"),
    [
        ("body", ("data.quantity * 2", "data.quantity * 3"), "pricing.quote"),
        ("body_of_method_with_data", ("price=11", "price=12"), "stock.check"),
        ("body_of_method_with_context", ("price=22", "price=23"), "stock.hold"),
        (
            "comment",
            ("def quote(ctx, data):\n", "def quote(ctx, data):\n    # Twice.\n"),
            "pricing.quote",
        ),
        ("formatting", ("data.quantity * 2", "data.quantity*2"), "pricing.quote"),
    ],
)
def test_changed_source_fails_until_the_file_is_updated(
    deploy, run_lock, check_fails, lock, _case, replacement, name
):
    deploy(HOST)
    run_lock()
    deploy(_changed(HOST, replacement))

    check_fails(_source_message(name))
    run_lock()

    assert run_lock("--check") == f"{lock} matches the 3 registered action(s).\n"


def test_moved_function_is_not_changed(deploy, run_lock, lock):
    deploy(HOST)
    run_lock()

    deploy("# A new first line.\n" + HOST)

    assert run_lock("--check") == f"{lock} matches the 3 registered action(s).\n"


def test_action_without_readable_source_is_named(deploy, run_lock, lock):
    class Callable:
        def __call__(self, ctx, data):
            return None

    deploy("")
    registry.action("odd.callable")(Callable())

    with pytest.raises(CommandError, match="^The source of action odd.callable cannot be read: "):
        run_lock()

    assert lock.exists() is False


# ----------------------------------------------------------------------------- added and removed


@pytest.mark.parametrize(
    ("_case", "before", "after", "message", "total"),
    [
        ("added", HOST, HOST + EXTRA, "pricing.extra: is not in the file.", 4),
        (
            "removed",
            HOST + EXTRA,
            HOST,
            "pricing.extra: is in the file, but is no longer registered. Before you update the "
            "file, check that nothing needs it: manage.py rule_engine_action_usage pricing.extra",
            3,
        ),
    ],
)
def test_other_set_of_actions_fails_until_the_file_is_updated(
    deploy, run_lock, check_fails, lock, _case, before, after, message, total
):
    deploy(before)
    run_lock()
    deploy(after)

    check_fails(message)
    run_lock()

    assert run_lock("--check") == f"{lock} matches the {total} registered action(s).\n"


def test_writing_names_the_entries_it_removes(deploy, run_lock, lock):
    deploy(HOST + EXTRA)
    run_lock()
    deploy(HOST)

    assert run_lock() == (
        "Removed pricing.extra. Check that nothing needs it: "
        "manage.py rule_engine_action_usage pricing.extra\n"
        f"Wrote 3 action(s) to {lock}.\n"
    )


def test_check_without_a_file_fails(deploy, run_lock, lock):
    deploy(HOST)

    with pytest.raises(CommandError) as caught:
        run_lock("--check")

    assert str(caught.value) == (
        f"{lock} does not exist. Create it with: manage.py rule_engine_actions_lock {lock}"
    )
    assert lock.exists() is False


@pytest.mark.parametrize("options", [(), ("--check",)])
@pytest.mark.parametrize(
    "text", ["<<<<<<< HEAD\n{}\n", "[]", '{"pricing.quote": {"input": "abc"}}']
)
def test_unreadable_file_is_reported_and_kept(deploy, run_lock, lock, text, options):
    deploy(HOST)
    lock.write_text(text)

    with pytest.raises(CommandError) as caught:
        run_lock(*options)

    assert str(caught.value) == f"{lock} is not a valid actions file. Restore it from git."
    assert lock.read_text() == text


# ----------------------------------------------------------------------------- usage

END = {"type": "end", "outcome": "done"}
WAIT = {"type": "delay", "seconds": 60, "next": "act"}
UNUSED = {"start": "done", "steps": {"done": END}}


def _act(name="test.write", next_step="done", **extra):
    return {"type": "action", "action": name, "next": next_step, **extra}


def _waits_then(step):
    return {"start": "wait", "steps": {"wait": WAIT, "act": step, "done": END}}


DIRECT = _waits_then(_act())
IN_COMPENSATE = _waits_then(
    _act("test.count", compensate={"type": "action", "action": "test.write"})
)
IN_COMPENSATE_OF_REQUEST = _waits_then(
    {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "POST",
        "path": "/api/x",
        "next": "done",
        "compensate": {"type": "action", "action": "test.write"},
    }
)
IN_BRANCH = {
    "start": "fork",
    "steps": {
        "fork": {
            "type": "parallel",
            "branches": {"a": {"start": "act"}, "b": {"start": "joined"}},
            "next": "done",
        },
        "act": _act(next_step="acted"),
        "acted": {"type": "branch_end"},
        "joined": {"type": "branch_end"},
        "done": END,
    },
}


@pytest.fixture
def find_usage(capsys):
    def find(name="test.write"):
        call_command("rule_engine_action_usage", name)
        return capsys.readouterr().out.splitlines()

    return find


def _publish(flow, definition):
    return publish(flow, with_declared_undo(definition), acknowledge_breaking=True)


@pytest.mark.parametrize(
    ("_case", "definition"),
    [
        ("step", DIRECT),
        ("compensate_of_an_action", IN_COMPENSATE),
        ("compensate_of_a_request", IN_COMPENSATE_OF_REQUEST),
        ("branch", IN_BRANCH),
    ],
)
def test_active_version_needs_its_actions(connector, make_flow, find_usage, _case, definition):
    make_flow(definition, slug="order")
    make_flow(UNUSED, slug="other")

    assert find_usage() == ["acme/order version 1: active, 0 open run(s)"]


def test_open_runs_of_an_archived_version_need_its_actions(make_flow, start, settle, find_usage):
    flow = make_flow(DIRECT, slug="order")
    runs = [start(flow), start(flow), start(flow)]
    settle()
    FlowRun.objects.filter(pk=runs[0].pk).update(status=RunStatus.COMPENSATED)
    _publish(flow, UNUSED)
    archived = flow.versions.get(number=1)
    assert archived.status == VersionStatus.ARCHIVED

    assert find_usage() == ["acme/order version 1: archived, 2 open run(s)"]


OPEN = {
    RunStatus.QUEUED,
    RunStatus.PENDING,
    RunStatus.RUNNING,
    RunStatus.WAITING,
    RunStatus.FORKED,
    RunStatus.COMPENSATING,
}


@pytest.mark.parametrize("status", RunStatus.values)
def test_which_runs_are_open(make_flow, start, settle, find_usage, status):
    flow = make_flow(DIRECT, slug="order")
    run = start(flow)
    settle()
    _publish(flow, UNUSED)
    FlowRun.objects.filter(pk=run.pk).update(status=status)

    assert find_usage() == (
        ["acme/order version 1: archived, 1 open run(s)"]
        if status in OPEN
        else ["test.write is not used."]
    )


def test_every_version_in_use_is_listed_in_order(make_flow, start, settle, find_usage):
    second = make_flow(DIRECT, slug="second")
    start(second)
    settle()
    _publish(second, IN_COMPENSATE)
    make_flow(DIRECT, slug="first")

    assert find_usage() == [
        "acme/first version 1: active, 0 open run(s)",
        "acme/second version 1: archived, 1 open run(s)",
        "acme/second version 2: active, 0 open run(s)",
    ]


@pytest.mark.parametrize("status", [RunStatus.SUCCEEDED, RunStatus.FAILED])
def test_not_used(make_flow, start, settle, find_usage, status):
    """Neither a draft nor an archived version without open runs needs an action."""
    flow = make_flow(DIRECT)
    run = start(flow)
    settle()
    _publish(flow, UNUSED)
    FlowRun.objects.filter(pk=run.pk).update(status=status)
    service.create_draft(flow, with_declared_undo(DIRECT))

    assert find_usage() == ["test.write is not used."]


def test_unknown_action_is_an_error(db, capsys):
    with pytest.raises(CommandError) as caught:
        call_command("rule_engine_action_usage", "test.unknown")

    assert str(caught.value) == "Action not registered: test.unknown"
    assert caught.value.returncode == 1
    assert capsys.readouterr().out == ""


def test_action_that_was_removed_too_early_is_an_error_with_its_usage(
    make_flow, monkeypatch, capsys
):
    make_flow(DIRECT, slug="order")
    monkeypatch.delitem(registry._REGISTRY, "test.write")

    with pytest.raises(CommandError, match="^Action not registered: test.write$"):
        call_command("rule_engine_action_usage", "test.write")

    assert capsys.readouterr().out == "acme/order version 1: active, 0 open run(s)\n"


@pytest.mark.parametrize(
    ("_case", "name", "usage_lines", "errors"),
    [
        ("used", "test.write", ["acme/b version 1: active, 0 open run(s)"], []),
        ("not_used", "test.count", [], []),
        ("unknown", "test.unknown", [], ["Action not registered: test.unknown"]),
    ],
)
def test_definition_that_cannot_be_read_is_named(
    make_flow, capsys, _case, name, usage_lines, errors
):
    broken = make_flow(UNUSED, slug="a")
    make_flow(DIRECT, slug="b")
    FlowVersion.objects.filter(flow=broken).update(definition={"steps": "secret-value"})

    with pytest.raises(CommandError) as caught:
        call_command("rule_engine_action_usage", name)

    assert capsys.readouterr().out.splitlines() == [
        "acme/a version 1: active, 0 open run(s), definition cannot be read",
        *usage_lines,
    ]
    assert str(caught.value).splitlines() == [
        *errors,
        f"1 definition(s) cannot be read, so they may need {name}.",
    ]


def test_definitions_are_not_all_in_memory_at_once(
    make_flow, find_usage, monkeypatch, django_assert_num_queries
):
    for _ in range(9):
        make_flow(DIRECT)
    monkeypatch.setattr(usage, "CHUNK_SIZE", 2)
    alive = weakref.WeakSet()
    most = []
    load = FlowVersion.from_db.__func__

    def from_db(cls, *args, **kwargs):
        version = load(cls, *args, **kwargs)
        alive.add(version)
        most.append(len(alive))
        return version

    monkeypatch.setattr(FlowVersion, "from_db", classmethod(from_db))

    with django_assert_num_queries(3):
        lines = find_usage()

    assert len(lines) == 9
    assert len(most) == 9
    assert max(most) <= 4  # the chunk that is being read, and the one before it
