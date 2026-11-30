from collections.abc import Callable
from typing import Any, cast

from asyncpg import Record
from pydantic import BaseModel


def deserialize_records[T: BaseModel, Result](
    records: list[Record],
    model: type[T] | Callable[[Record], Result] | None,
) -> list[Record] | list[T] | list[Result]:
    if model is None:
        return records

    if isinstance(model, type) and issubclass(model, BaseModel):
        model_type = cast(type[T], model)
        return [model_type(**record) for record in records]

    return [model(record) for record in records]


def deserialize_row[T: BaseModel, Result](
    record: Record | None,
    model: type[T] | Callable[[Record], Result] | None,
) -> Record | T | Result | None:
    if record is None or model is None:
        return record

    if isinstance(model, type) and issubclass(model, BaseModel):
        model_type = cast(type[T], model)
        return model_type(**record)

    return model(record)


def deserialize_value[Result](value: Any, model: Callable[[Any], Result] | None) -> Any:
    if value is None or model is None:
        return value

    return model(value)
