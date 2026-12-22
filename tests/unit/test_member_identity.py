from src.transformations.member_transformations import (
    add_member_key
)


def test_member_identity(spark):

    data = [

        ("AUS_PROFILE", "001", None),

        ("IND_PROFILE", "001", None),

        ("IND_PROFILE", "101", "GLOBAL1"),

        ("AUS_PROFILE", "202", "GLOBAL1")
    ]

    df = spark.createDataFrame(

        data,

        """
        source_system STRING,
        member_id STRING,
        global_member_id STRING
        """
    )

    result = add_member_key(
        df
    ).collect()

    keys = {
        row["member_key"]
        for row in result
    }

    assert keys == {

        "local:AUS_PROFILE:001",

        "local:IND_PROFILE:001",

        "global:GLOBAL1"
    }