# -*- coding: utf-8 -*-
"""Configuration de pytest : les tests utilisent tests/config_ci.yaml (échantillon)."""
import os
import sys
from pathlib import Path

os.environ.setdefault("PROJET_CONFIG", "tests/config_ci.yaml")
RACINE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RACINE / "scripts"))
sys.path.insert(0, str(RACINE / "app"))
