from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

ROOT_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT_DIR / "data" / "raw"

TRIPS_FILE = RAW_DIR / "yellow_tripdata_2024-01.parquet"
ZONES_FILE = RAW_DIR / "taxi_zone_lookup.csv"


def profile_trips():
    print("\n" + "=" * 60)
    print("YELLOW TAXI DATA PROFILING")
    print("=" * 60)

    # Inspect Parquet metadata before loading data
    metadata = pq.ParquetFile(TRIPS_FILE)

    print("\nParquet metadata:")
    print(f"Total rows: {metadata.metadata.num_rows:,}")
    print(f"Row groups: {metadata.num_row_groups}")
    print(f"File size: {TRIPS_FILE.stat().st_size / 1024**2:.2f} MiB")

    trips = pd.read_parquet(TRIPS_FILE)

    print("\nDataset shape:")
    print(trips.shape)

    print("\nColumn names:")
    print(trips.columns.tolist())

    print("\nData types:")
    print(trips.dtypes)

    print("\nSample records:")
    print(trips.head().to_string())

    print("\nMissing values:")
    missing = pd.DataFrame({
        "null_count": trips.isna().sum(),
        "null_percentage": trips.isna().mean() * 100,
    })
    print(missing.round(2).to_string())

    print("\nExact duplicate records:")
    print(trips.duplicated().sum())

    print("\nMemory usage (MiB):")
    print(round(trips.memory_usage(deep=True).sum() / 1024**2, 2))

    print("\nPickup timestamp range:")
    print(trips["tpep_pickup_datetime"].min())
    print(trips["tpep_pickup_datetime"].max())

    print("\nPotential data quality issues:")

    duration = (
        trips["tpep_dropoff_datetime"]
        - trips["tpep_pickup_datetime"]
    ).dt.total_seconds()

    checks = {
        "Negative fares": (trips["fare_amount"] < 0).sum(),
        "Zero fares": (trips["fare_amount"] == 0).sum(),
        "Negative distances": (trips["trip_distance"] < 0).sum(),
        "Zero distances": (trips["trip_distance"] == 0).sum(),
        "Non-positive trip duration": (duration <= 0).sum(),
        "Zero passengers": (trips["passenger_count"] == 0).sum(),
        "Pickup outside January 2024": (
            (trips["tpep_pickup_datetime"] < "2024-01-01")
            | (trips["tpep_pickup_datetime"] >= "2024-02-01")
        ).sum(),
    }

    for name, count in checks.items():
        print(f"{name}: {count:,}")

    return trips


def profile_zones(trips):
    print("\n" + "=" * 60)
    print("TAXI ZONE DATA PROFILING")
    print("=" * 60)

    zones = pd.read_csv(ZONES_FILE)

    print("\nDataset shape:")
    print(zones.shape)

    print("\nData types:")
    print(zones.dtypes)

    print("\nSample records:")
    print(zones.head().to_string())

    print("\nMissing values:")
    print(zones.isna().sum())

    print("\nUnique location IDs:")
    print(zones["LocationID"].nunique())

    print("\nDuplicate location IDs:")
    print(zones["LocationID"].duplicated().sum())

    print("\nBorough distribution:")
    print(zones["Borough"].value_counts())

    print("\nReferential integrity checks:")

    valid_ids = zones["LocationID"]

    invalid_pickup = ~trips["PULocationID"].isin(valid_ids)
    invalid_dropoff = ~trips["DOLocationID"].isin(valid_ids)

    print(f"Unmatched pickup locations: {invalid_pickup.sum():,}")
    print(f"Unmatched dropoff locations: {invalid_dropoff.sum():,}")


if __name__ == "__main__":
    trips = profile_trips()
    profile_zones(trips)
    print("\nData profiling completed successfully.")
