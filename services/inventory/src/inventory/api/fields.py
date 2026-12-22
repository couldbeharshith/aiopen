from typing import Annotated, Any

from pydantic import StringConstraints

from common.problems import PROBLEM_MEDIA_TYPE

SKU_PART_MAX_LENGTH = 128

SkuPart = Annotated[str, StringConstraints(min_length=1, max_length=SKU_PART_MAX_LENGTH)]


def problem(description: str) -> dict[str, Any]:
    """OpenAPI `responses` entry for a problem details answer."""
    return {"description": description, "content": {PROBLEM_MEDIA_TYPE: {}}}
