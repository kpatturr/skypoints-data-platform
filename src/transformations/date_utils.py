from pyspark.sql import functions as F


def clean_string(column):

    value = F.trim(column)

    return F.when(
        F.upper(value).isin("", "NULL"),
        F.lit(None).cast("string")
    ).otherwise(value)


def parse_date(
    column,
    date_format,
    compact_date=False
):

    value = clean_string(column)

    if compact_date:

        value = F.when(
            value.rlike(
                r"^[0-9]{7,8}$"
            ),
            F.lpad(value, 8, "0")
        )

    return F.try_to_timestamp(
        value,
        F.lit(date_format)
    ).cast("date")


def calculate_age(dob, as_of_date):

    years = (
        F.year(as_of_date)
        - F.year(dob)
    )

    birthday_pending = (
        F.date_format(
            as_of_date, "MMdd"
        )
        < F.date_format(
            dob, "MMdd"
        )
    )

    return F.when(
        dob <= as_of_date,
        years - F.when(
            birthday_pending, 1
        ).otherwise(0)
    ).cast("int")


def calculate_stale_member(
    last_flight_date,
    as_of_date
):

    return F.when(
        last_flight_date <= as_of_date,
        F.datediff(
            as_of_date,
            last_flight_date
        ) > 90
    )