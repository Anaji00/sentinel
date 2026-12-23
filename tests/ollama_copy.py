"""A second copy of shared.utils.ollama, for tests that need it to read a changed environment.

The module reads its settings once, at import. importlib.reload() re-reads them but also replaces the module's exception classes in
place, so code that imported the old ones no longer catches the new ones for the rest of the process.
"""
import importlib.util
import pathlib
from types import ModuleType

SOURCE = pathlib.Path(__file__).resolve().parents[1] / "shared" / "utils" / "ollama.py"


def private_ollama() -> ModuleType:
    """The module as the current environment would load it, registered nowhere."""
    spec = importlib.util.spec_from_file_location("shared.utils.ollama", SOURCE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
