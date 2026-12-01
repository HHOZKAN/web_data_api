"""filrouge — petite bibliothèque partagée pour l'étape M1 (Sourcing).

Fournit le strict nécessaire pour que TOUTES les équipes produisent une sortie
conforme au « Contrat de sortie M1 → M2 » (voir docs/OUTPUT_CONTRACT.md) :

    net       — HTTP robuste (retries, backoff, limiteur de débit, pagination)
    writers   — écriture Parquet / JSONL.gz partitionnée et idempotente
    manifest  — génération du MANIFEST.json

Ces helpers ne cachent pas la difficulté pédagogique de M1 (consommer une API,
gérer quotas/pagination) : ils standardisent seulement la SORTIE, pour que le
relais vers M2 soit identique d'un sujet à l'autre.
"""

import sys as _sys

# Windows : la console par défaut (cp1252) plante à l'impression de caractères
# non représentables (→, µ, …). On force stdout/stderr en UTF-8 dès l'import de
# filrouge — tous les pipelines l'importent, donc le correctif est global.
for _stream in (_sys.stdout, _sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8")  # Python 3.7+
    except Exception:
        pass

from . import net, writers, manifest

__all__ = ["net", "writers", "manifest"]
__version__ = "1.0"
