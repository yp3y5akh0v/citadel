"""Guard that _core.pyi stays in sync with the compiled module."""

import ast
import inspect
import re
from pathlib import Path

import citadeldb
from citadeldb import _core

# Absent from builds made with --no-default-features.
OPTIONAL = {"KodamaEmbedder", "CrossEncoder"}


def stub_text() -> str:
    return (Path(citadeldb.__file__).parent / "_core.pyi").read_text(encoding="utf-8")


def test_stub_and_py_typed_are_shipped():
    pkg = Path(citadeldb.__file__).parent
    assert (pkg / "_core.pyi").is_file()
    assert (pkg / "py.typed").is_file()


def test_stub_symbols_exist_at_runtime():
    text = stub_text()
    declared = set(re.findall(r"^class (\w+)", text, re.M))
    declared |= set(re.findall(r"^def (\w+)", text, re.M))
    declared = {name for name in declared if not name.startswith("_")}
    missing = {n for n in declared if n not in OPTIONAL and not hasattr(_core, n)}
    assert not missing, f"stub declares symbols absent from _core: {sorted(missing)}"


def test_public_types_are_documented():
    declared = set(re.findall(r"^class (\w+)", stub_text(), re.M))
    runtime = {
        n
        for n in dir(_core)
        if not n.startswith("_") and isinstance(getattr(_core, n), type)
    }
    undocumented = runtime - declared
    assert not undocumented, f"_core types missing from the stub: {sorted(undocumented)}"


def test_database_options_signature_matches_stub():
    tree = ast.parse(stub_text())
    options = next(
        node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "DatabaseOptions"
    )
    initializer = next(
        node
        for node in options.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == "__init__"
    )
    stub_parameters = [argument.arg for argument in initializer.args.kwonlyargs]
    runtime_parameters = list(inspect.signature(_core.DatabaseOptions).parameters)
    assert runtime_parameters == stub_parameters


def test_stub_methods_cover_runtime():
    """Every public method/property of a runtime class must be in its stub block."""
    # Parsed, so a docstring line such as "Presets: ..." is not read as a field.
    stub_methods: dict[str, set[str]] = {}
    for node in ast.parse(stub_text()).body:
        if not isinstance(node, ast.ClassDef):
            continue
        declared = stub_methods.setdefault(node.name, set())
        for member in node.body:
            if isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef)):
                declared.add(member.name)
            elif isinstance(member, ast.AnnAssign) and isinstance(member.target, ast.Name):
                declared.add(member.target.id)  # bare #[pyo3(get)] field annotation
    object_attrs = set(dir(object))
    keep = {"__enter__", "__exit__", "__len__"}
    for name, declared in stub_methods.items():
        if not hasattr(_core, name):
            continue
        cls = getattr(_core, name)
        if not isinstance(cls, type) or issubclass(cls, BaseException):
            continue  # exceptions inherit BaseException's methods; the stub declares the base only
        runtime = {
            m
            for m in dir(cls)
            if (not m.startswith("_") or m in keep) and m not in object_attrs
        }
        # Filter the stub side the same way so __init__/__repr__ aren't read as phantoms.
        declared_public = {
            d for d in declared if (not d.startswith("_") or d in keep) and d not in object_attrs
        }
        missing = runtime - declared_public
        assert not missing, f"{name}: stub missing {sorted(missing)}"
        phantom = declared_public - runtime
        assert not phantom, f"{name}: stub declares methods absent at runtime: {sorted(phantom)}"
