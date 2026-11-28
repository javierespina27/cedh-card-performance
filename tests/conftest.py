import os
from pathlib import Path

# Los workers de Spark son procesos Python aparte: necesitan ver el paquete
# aunque no se haya instalado con `pip install -e .`
SRC = str(Path(__file__).resolve().parents[1] / "src")
os.environ["PYTHONPATH"] = os.pathsep.join(filter(None, [SRC, os.environ.get("PYTHONPATH")]))
