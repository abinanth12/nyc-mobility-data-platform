from datetime import date

import duckdb
import pytest

from src.gold import build_dimensions as dimensions


@pytest.fixture
def con():
    connection = duckdb.connect(":memory:")

    yield connection

    connection.close()


@pytest.fixture
def dimension_environment(con, tmp_path, monkeypatch):
    zone_path = tmp_path / "taxi_zone_lookup.csv"
    silver_path = tmp_path / "trips.parquet"
    output_path = tmp_path / "dimensions"

    output_path.mkdir()

    zone_path.write_text(
        "LocationID,Borough,Zone,service_zone\n"
        "1, EWR , Newark Airport , EWR \n"
        "2, Queens , Jamaica Bay , Boro Zone \n"
        "3, Bronx , Allerton , Boro Zone \n",
        encoding="utf-8",
    )

    con.execute(
        """
        CREATE TABLE sample_trips (
            pickup_date DATE,
            payment_type BIGINT,
            vendor_id INTEGER
        )
        """
    )

    con.execute(
        """
        INSERT INTO sample_trips VALUES
            ('2024-02-28', 1, 1),
            ('2024-02-29', 2, 2),
            ('2024-03-02', 99, 99),
            ('2024-03-03', NULL, NULL)
        """
    )

    con.execute(
        f"""
        COPY sample_trips
        TO '{silver_path.as_posix()}'
        (FORMAT PARQUET)
        """
    )

    monkeypatch.setattr(
        dimensions,
        "ZONE_SOURCE",
        zone_path.as_posix(),
    )

    monkeypatch.setattr(
        dimensions,
        "SILVER_SOURCE",
        silver_path.as_posix(),
    )

    monkeypatch.setattr(
        dimensions,
        "DIMENSION_PATH",
        output_path.as_posix(),
    )

    return output_path


def test_validate_dimension_success(con):
    con.execute(
        """
        CREATE TABLE test_dimension AS
        SELECT * FROM (VALUES (1), (2), (3))
        AS t(id)
        """
    )

    assert dimensions.validate_dimension(
        con, "test_dimension", "id"
    ) == 3


def test_validate_empty_dimension(con):
    con.execute(
        "CREATE TABLE test_dimension (id INTEGER)"
    )

    with pytest.raises(RuntimeError, match="is empty"):
        dimensions.validate_dimension(
            con, "test_dimension", "id"
        )


def test_validate_duplicate_keys(con):
    con.execute(
        """
        CREATE TABLE test_dimension AS
        SELECT * FROM (VALUES (1), (1))
        AS t(id)
        """
    )

    with pytest.raises(
        RuntimeError, match="duplicate keys"
    ):
        dimensions.validate_dimension(
            con, "test_dimension", "id"
        )


def test_validate_missing_keys(con):
    con.execute(
        """
        CREATE TABLE test_dimension AS
        SELECT * FROM (VALUES (1), (NULL))
        AS t(id)
        """
    )

    with pytest.raises(
        RuntimeError, match="missing keys"
    ):
        dimensions.validate_dimension(
            con, "test_dimension", "id"
        )


def test_build_dim_location(
    con, dimension_environment
):
    dimensions.build_dim_location(con)

    records = con.execute(
        """
        SELECT *
        FROM dim_location
        ORDER BY location_id
        """
    ).fetchall()

    assert len(records) == 3

    assert records[0] == (
        1,
        "EWR",
        "Newark Airport",
        "EWR",
    )

    assert records[1] == (
        2,
        "Queens",
        "Jamaica Bay",
        "Boro Zone",
    )

    assert (
        dimension_environment / "dim_location.parquet"
    ).exists()


def test_location_key_data_type(
    con, dimension_environment
):
    dimensions.build_dim_location(con)

    result = con.execute(
        """
        SELECT typeof(location_id)
        FROM dim_location
        LIMIT 1
        """
    ).fetchone()[0]

    assert result == "INTEGER"


def test_build_dim_date(
    con, dimension_environment
):
    dimensions.build_dim_date(con)

    result = con.execute(
        """
        SELECT
            COUNT(*),
            MIN(full_date),
            MAX(full_date)
        FROM dim_date
        """
    ).fetchone()

    assert result == (
        5,
        date(2024, 2, 28),
        date(2024, 3, 3),
    )


def test_date_dimension_leap_year(
    con, dimension_environment
):
    dimensions.build_dim_date(con)

    result = con.execute(
        """
        SELECT
            date_key,
            month_name,
            day_of_month,
            day_name
        FROM dim_date
        WHERE full_date = '2024-02-29'
        """
    ).fetchone()

    assert result == (
        20240229,
        "February",
        29,
        "Thursday",
    )


def test_date_dimension_weekend(
    con, dimension_environment
):
    dimensions.build_dim_date(con)

    result = con.execute(
        """
        SELECT full_date
        FROM dim_date
        WHERE is_weekend
        ORDER BY full_date
        """
    ).fetchall()

    assert result == [
        (date(2024, 3, 2),),
        (date(2024, 3, 3),),
    ]


def test_date_dimension_calendar_attributes(
    con, dimension_environment
):
    dimensions.build_dim_date(con)

    result = con.execute(
        """
        SELECT
            year,
            quarter,
            month,
            day_of_week,
            week_of_year,
            is_weekend
        FROM dim_date
        WHERE date_key = 20240301
        """
    ).fetchone()

    assert result == (
        2024,
        1,
        3,
        5,
        9,
        False,
    )


def test_date_dimension_empty_source(
    con, dimension_environment, tmp_path, monkeypatch
):
    empty_path = tmp_path / "empty.parquet"

    con.execute(
        """
        CREATE TABLE empty_trips (
            pickup_date DATE
        )
        """
    )

    con.execute(
        f"""
        COPY empty_trips
        TO '{empty_path.as_posix()}'
        (FORMAT PARQUET)
        """
    )

    monkeypatch.setattr(
        dimensions,
        "SILVER_SOURCE",
        empty_path.as_posix(),
    )

    with pytest.raises(
        RuntimeError,
        match="Cannot determine Silver date range",
    ):
        dimensions.build_dim_date(con)


def test_payment_known_codes(
    con, dimension_environment
):
    dimensions.build_dim_payment(con)

    result = con.execute(
        """
        SELECT
            payment_type,
            payment_description,
            is_known_code
        FROM dim_payment
        WHERE payment_type IN (1, 2)
        ORDER BY payment_type
        """
    ).fetchall()

    assert result == [
        (1, "Credit card", True),
        (2, "Cash", True),
    ]


def test_payment_missing_code(
    con, dimension_environment
):
    dimensions.build_dim_payment(con)

    result = con.execute(
        """
        SELECT
            payment_description,
            is_known_code
        FROM dim_payment
        WHERE payment_type = -1
        """
    ).fetchone()

    assert result == (
        "Missing payment type",
        False,
    )


def test_payment_unrecognized_code(
    con, dimension_environment
):
    dimensions.build_dim_payment(con)

    result = con.execute(
        """
        SELECT
            payment_description,
            is_known_code
        FROM dim_payment
        WHERE payment_type = 99
        """
    ).fetchone()

    assert result == (
        "Unrecognized payment code 99",
        False,
    )


def test_payment_dimension_unique_keys(
    con, dimension_environment
):
    dimensions.build_dim_payment(con)

    result = con.execute(
        """
        SELECT
            COUNT(*),
            COUNT(DISTINCT payment_type)
        FROM dim_payment
        """
    ).fetchone()

    assert result == (9, 9)


def test_vendor_known_codes(
    con, dimension_environment
):
    dimensions.build_dim_vendor(con)

    result = con.execute(
        """
        SELECT
            vendor_id,
            vendor_name,
            is_known_code
        FROM dim_vendor
        WHERE vendor_id IN (1, 2, 6, 7)
        ORDER BY vendor_id
        """
    ).fetchall()

    assert result == [
        (1, "Creative Mobile Technologies", True),
        (2, "Curb Mobility", True),
        (6, "Myle Technologies", True),
        (7, "Helix", True),
    ]


def test_vendor_missing_code(
    con, dimension_environment
):
    dimensions.build_dim_vendor(con)

    result = con.execute(
        """
        SELECT
            vendor_name,
            is_known_code
        FROM dim_vendor
        WHERE vendor_id = -1
        """
    ).fetchone()

    assert result == (
        "Missing vendor",
        False,
    )


def test_vendor_unrecognized_code(
    con, dimension_environment
):
    dimensions.build_dim_vendor(con)

    result = con.execute(
        """
        SELECT
            vendor_name,
            is_known_code
        FROM dim_vendor
        WHERE vendor_id = 99
        """
    ).fetchone()

    assert result == (
        "Unrecognized vendor code 99",
        False,
    )


def test_vendor_dimension_unique_keys(
    con, dimension_environment
):
    dimensions.build_dim_vendor(con)

    result = con.execute(
        """
        SELECT
            COUNT(*),
            COUNT(DISTINCT vendor_id)
        FROM dim_vendor
        """
    ).fetchone()

    assert result == (6, 6)


@pytest.mark.parametrize(
    "builder, table_name, expected_count",
    [
        (
            dimensions.build_dim_location,
            "dim_location",
            3,
        ),
        (
            dimensions.build_dim_date,
            "dim_date",
            5,
        ),
        (
            dimensions.build_dim_payment,
            "dim_payment",
            9,
        ),
        (
            dimensions.build_dim_vendor,
            "dim_vendor",
            6,
        ),
    ],
)
def test_dimension_parquet_output(
    con,
    dimension_environment,
    builder,
    table_name,
    expected_count,
):
    builder(con)

    output_file = (
        dimension_environment / f"{table_name}.parquet"
    )

    assert output_file.exists()

    actual_count = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)",
        [output_file.as_posix()],
    ).fetchone()[0]

    assert actual_count == expected_count


@pytest.mark.parametrize(
    "builder, table_name",
    [
        (
            dimensions.build_dim_location,
            "dim_location",
        ),
        (
            dimensions.build_dim_date,
            "dim_date",
        ),
        (
            dimensions.build_dim_payment,
            "dim_payment",
        ),
        (
            dimensions.build_dim_vendor,
            "dim_vendor",
        ),
    ],
)
def test_dimension_reprocessing(
    con,
    dimension_environment,
    builder,
    table_name,
):
    builder(con)

    output_file = (
        dimension_environment / f"{table_name}.parquet"
    )

    first_result = con.execute(
        """
        SELECT *
        FROM read_parquet(?)
        ORDER BY 1
        """,
        [output_file.as_posix()],
    ).fetchall()

    builder(con)

    second_result = con.execute(
        """
        SELECT *
        FROM read_parquet(?)
        ORDER BY 1
        """,
        [output_file.as_posix()],
    ).fetchall()

    assert first_result == second_result