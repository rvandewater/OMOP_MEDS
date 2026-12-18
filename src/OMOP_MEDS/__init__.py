from importlib.metadata import PackageNotFoundError, version
from importlib.resources import files

from omegaconf import OmegaConf

__package_name__ = "OMOP_MEDS"
try:
    __version__ = version(__package_name__)
except PackageNotFoundError:  # pragma: no cover
    __version__ = "unknown"

# The MESSY spec registered as `OMOP` (see pyproject.toml).
EVENT_CFG = files(__package_name__).joinpath("configs/event_configs.yaml")
# Pre-MEDS table configs, one per OMOP CDM version (see omop_versions.py), and the settings they share.
PRE_MEDS_CFG_DIR = files(__package_name__).joinpath("configs/pre_MEDS")
PRE_MEDS_COMMON_CFG = PRE_MEDS_CFG_DIR.joinpath("common.yaml")
DATASET_CFG = files(__package_name__).joinpath("dataset.yaml")

dataset_info = OmegaConf.load(DATASET_CFG)
premeds_cfg = OmegaConf.load(PRE_MEDS_COMMON_CFG)


def __getattr__(name: str):
    # Imported on first use: every stage process imports this package, and `convert_in_process` needs polars and
    # MEDS-Extract.
    if name == "convert_in_process":
        from .in_process import convert_in_process

        return convert_in_process
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "EVENT_CFG",
    "PRE_MEDS_CFG_DIR",
    "PRE_MEDS_COMMON_CFG",
    "DATASET_CFG",
    "dataset_info",
    "__package_name__",
    "__version__",
    "convert_in_process",
]
