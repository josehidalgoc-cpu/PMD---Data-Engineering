"""Run the repository suite inside the project's Spark distribution."""
from pathlib import Path
import pytest
from ml.riesgo_justin.fixtures import generate

generate(Path('/app/contratos/fixtures'))
raise SystemExit(pytest.main(['tests', '-q', '--junitxml=/app/outputs/validation/pytest.xml']))
