from pydantic import BaseModel, ConfigDict


class DomainModel(BaseModel):
    """An immutable value that rejects unknown fields."""

    model_config = ConfigDict(frozen=True, extra="forbid")
