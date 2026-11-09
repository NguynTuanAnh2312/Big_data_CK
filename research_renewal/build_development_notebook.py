"""Build NB08 with ordinary executable cells and external provenance JSON."""
from pathlib import Path
import runpy

runpy.run_path(str(Path(__file__).with_name("build_native_development_notebook.py")), run_name="__main__")
