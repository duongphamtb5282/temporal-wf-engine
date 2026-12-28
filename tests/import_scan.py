"""Finds out, without running anything, whether a module can reach something it must not."""

import ast
from collections.abc import Iterable
from pathlib import Path

# As an attribute, an imported name or the text in ``getattr(x, "now")``. The modules are here
# because allowed modules import them too: ``dataclasses.sys`` is ``sys``.
# The packages of the engine. ``flow_temporal`` is not one of them: the engine never imports it.
ENGINE_PACKAGES = ("flow_common", "flow_core", "flow_integrations", "flow_api", "flow_legacy")
IMPURE_MEMBERS = {"now", "utcnow", "today", "localtime", "formatdate", "make_msgid"}
IMPURE_MEMBERS |= {"sys", "os", "io", "time", "random", "socket", "builtins", "__import__"}
IMPURE_BUILTINS = {"__import__", "__builtins__", "eval", "exec", "compile", "open"}


def impure_uses(
    modules: Iterable[str],
    *,
    allowed: Iterable[str],
    forbidden: Iterable[str],
    follow: Iterable[str],
    roots: list[Path],
) -> list[str]:
    """Every way in which ``modules`` reach something impure, as ``a -> b -> c``.

    Imports are followed inside the ``follow`` packages, also when they stand in a function;
    ``forbidden`` names modules in there that must not be reached. Of all other modules only the
    ``allowed`` modules or names may be imported, so a module nobody thought of is reported.
    Reading the time, opening files and running code from text count too: none is an import.

    A name put together while running, as in ``getattr(x, "n" + "ow")``, is not seen. The test
    that runs the code in Temporal's sandbox covers what does happen then."""
    found = []
    waiting = [(module, module) for module in modules]
    seen = set()
    while waiting:
        module, chain = waiting.pop(0)
        if module in seen:
            continue
        seen.add(module)
        path = _file_of(module, roots)
        if path is None:
            continue
        tree = ast.parse(path.read_text())
        found += [f"{chain} -> {name}()" for name in _hidden_reads(tree)]
        for target in _imports(tree, module, is_package=path.name == "__init__.py"):
            if _inside(target, follow):
                for part in _with_parents(target):
                    if _inside(part, forbidden):
                        found.append(f"{chain} -> {part}")
                    else:
                        waiting.append((part, f"{chain} -> {part}"))
            elif not _inside(target, allowed) or target.rpartition(".")[2] in IMPURE_MEMBERS:
                found.append(f"{chain} -> {target}")
    return found


def imports_of(module: str, root: Path) -> list[str]:
    path = _file_of(module, [root])
    is_package = path.name == "__init__.py"
    return list(_imports(ast.parse(path.read_text()), module, is_package=is_package))


def names_used(module: str, root: Path) -> set[str]:
    """Every attribute, and every name asked for with ``getattr``."""
    names = set()
    for node in ast.walk(ast.parse(_file_of(module, [root]).read_text())):
        if isinstance(node, ast.Attribute):
            names.add(node.attr)
        elif isinstance(node, ast.Call) and getattr(node.func, "id", "") == "getattr":
            names |= {arg.value for arg in node.args[1:2] if isinstance(arg, ast.Constant)}
    return names


def modules_in(package: str, root: Path) -> list[str]:
    files = sorted((root / package.replace(".", "/")).rglob("*.py"))
    names = [".".join(file.relative_to(root).with_suffix("").parts) for file in files]
    return [name.removesuffix(".__init__") for name in names]


def engine_modules(root: Path) -> list[str]:
    return [module for package in ENGINE_PACKAGES for module in modules_in(package, root)]


def _inside(module: str, packages: Iterable[str]) -> bool:
    return any(module == name or module.startswith(f"{name}.") for name in packages)


def _file_of(module: str, roots: list[Path]) -> Path | None:
    for root in roots:
        base = root / module.replace(".", "/")
        for path in (base / "__init__.py", base.with_suffix(".py")):
            if path.exists():
                return path
    return None


def _imports(tree: ast.AST, module: str, *, is_package: bool) -> Iterable[str]:
    """What is imported. ``from a import b`` gives ``a.b``, which may be a module or a name."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level:
                parts = module.split(".")
                parts = parts[: len(parts) - node.level + is_package]
                base = ".".join([*parts, *([base] if base else [])])
            yield from (f"{base}.{alias.name}" for alias in node.names)


def _with_parents(name: str) -> Iterable[str]:
    """Importing ``a.b.c`` also runs ``a`` and ``a.b``."""
    parts = name.split(".")
    return (".".join(parts[:size]) for size in range(1, len(parts) + 1))


def _hidden_reads(tree: ast.AST) -> Iterable[str]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in IMPURE_MEMBERS:
            yield node.attr
        elif isinstance(node, ast.Name) and node.id in IMPURE_BUILTINS:
            # A field or variable that only has such a name reads nothing.
            if isinstance(node.ctx, ast.Load):
                yield node.id
        elif isinstance(node, ast.Call) and getattr(node.func, "id", "") == "getattr":
            names = [arg.value for arg in node.args[1:2] if isinstance(arg, ast.Constant)]
            yield from (name for name in names if name in IMPURE_MEMBERS)
