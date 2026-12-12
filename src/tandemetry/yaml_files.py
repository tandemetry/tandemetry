from pathlib import Path

import yaml
from pydantic import BaseModel, ValidationError


def load_yaml_model[Model: BaseModel](
    path: Path, model: type[Model], error: type[Exception], name: str
) -> Model:
    """`model` validated from the YAML file at `path`; any failure raises `error`."""
    try:
        return model.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
    except (OSError, yaml.YAMLError, ValidationError) as failure:
        raise error(f"invalid {name} {path}: {failure}") from failure
