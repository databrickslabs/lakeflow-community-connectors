"""Value conversions for HubSpot CRM rows: decimals and association columns."""

from decimal import Decimal, InvalidOperation
from typing import Dict, List

from pyspark.sql.types import ArrayType, LongType, StringType, StructField, StructType


def decimal_property(value):
    """Fit exact decimals and binary64 expansions into decimal(38,18)."""
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("Invalid HubSpot numeric property") from exc
    if not number.is_finite():
        raise ValueError("Nonfinite HubSpot numeric property")
    def packed(candidate):
        if candidate == 0:
            return Decimal(0)
        sign, digits, exponent = candidate.as_tuple()
        digits = list(digits)
        while digits and digits[-1] == 0:
            digits.pop()
            exponent += 1
        scale = max(-exponent, 0)
        integer_digits = max(len(digits) + exponent, 0)
        return sign, digits, exponent, scale, integer_digits

    parts = packed(number)
    if parts == Decimal(0):
        return Decimal(0)
    sign, digits, exponent, scale, integer_digits = parts
    if scale > 18:
        binary = float(number)
        if Decimal.from_float(binary) != number:
            raise ValueError("HubSpot numeric property exceeds decimal(38,18)")
        shortest = Decimal(str(binary))
        if not shortest.is_finite():
            raise ValueError("HubSpot numeric property exceeds decimal(38,18)")
        parts = packed(shortest)
        if parts == Decimal(0):
            return Decimal(0)
        sign, digits, exponent, scale, integer_digits = parts
    if scale > 18 or integer_digits > 20:
        raise ValueError("HubSpot numeric property exceeds decimal(38,18)")
    return Decimal((sign, tuple(digits), exponent))


def typed_association_type() -> ArrayType:
    return ArrayType(
        StructType(
            [
                StructField("id", StringType(), True),
                StructField("typeId", LongType(), True),
                StructField("category", StringType(), True),
                StructField("label", StringType(), True),
            ]
        ),
        True,
    )


def extract_associations(
    record: Dict,
    expected_associations: List[str],
    association_value_mode: str = "ids",
) -> Dict:
    """Extract association IDs or typed edge values from a hydrated record."""
    associations_data = record.get("associations", {})
    result = {}

    for association_type in expected_associations:
        association_list = []
        if association_type in associations_data:
            assoc_data = associations_data[association_type]
            if isinstance(assoc_data, dict) and "results" in assoc_data:
                values = assoc_data["results"]
            elif isinstance(assoc_data, list):
                values = assoc_data
            else:
                values = []
            if association_value_mode == "typed":
                association_list = [
                    {
                        "id": item.get("id"),
                        "typeId": item.get("typeId"),
                        "category": item.get("category"),
                        "label": item.get("label"),
                    }
                    for item in values
                    if isinstance(item, dict)
                ]
            else:
                association_list = [
                    str(item) if not isinstance(item, dict) else item.get("id", "")
                    for item in values
                ]

        result[association_type] = association_list

    return result
