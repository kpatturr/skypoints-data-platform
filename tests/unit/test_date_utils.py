import pytest

from datetime import date
from pyspark.sql import functions as F

from src.transformations.date_utils import (
    parse_date,
    calculate_age,
    calculate_stale_member
)


@pytest.mark.parametrize(

    "raw, fmt, compact, expected",

    [

        (
            "2022-05-11",
            "yyyy-MM-dd",
            False,
            date(2022, 5, 11)
        ),

        (
            "6/15/2022",
            "M/d/yyyy",
            False,
            date(2022, 6, 15)
        ),

        (
            "6152022",
            "MMddyyyy",
            True,
            date(2022, 6, 15)
        ),

        (
            "2021-13-13",
            "yyyy-MM-dd",
            False,
            None
        ),

        (
            "NULL",
            "yyyy-MM-dd",
            False,
            None
        ),

        (
            None,
            "yyyy-MM-dd",
            False,
            None
        )
    ]
)
def test_parse_date(
    spark,
    raw,
    fmt,
    compact,
    expected
):

    df = spark.createDataFrame(
        [(raw,)],
        "raw STRING"
    )

    result = df.select(

        parse_date(
            F.col("raw"),
            fmt,
            compact
        ).alias("parsed")

    ).first()

    assert result["parsed"] == expected

def test_age_and_stale_boundaries(spark):

    data = [

        (
            "birthday_today",
            date(2000, 12, 21),
            date(2026, 9, 21)
        ),

        (
            "birthday_tomorrow",
            date(2000, 12, 22),
            date(2026, 9, 22)
        ),

        (
            "missing_dates",
            None,
            None
        ),

        (
            "future_dates",
            date(2027, 1, 1),
            date(2026, 12, 22)
        ),

        (
            "recent_flight",
            date(1990, 1, 1),
            date(2026, 9, 23)
        )
    ]

    df = spark.createDataFrame(

        data,

        """
        scenario STRING,
        dob DATE,
        flight_date DATE
        """
    )

    as_of_date = F.lit(
        date(2026, 12, 21)
    )

    result = df.select(

        "scenario",

        calculate_age(
            F.col("dob"),
            as_of_date
        ).alias("age"),

        calculate_stale_member(
            F.col("flight_date"),
            as_of_date
        ).alias("stale_member")
    ).collect()

    values = {

        row["scenario"]: (
            row["age"],
            row["stale_member"]
        )

        for row in result
    }

    assert values["birthday_today"] == (
        26, True
    )

    assert values["birthday_tomorrow"] == (
        25, False
    )

    assert values["missing_dates"] == (
        None, None
    )

    assert values["future_dates"] == (
        None, None
    )

    assert values["recent_flight"] == (
        36, False
    )