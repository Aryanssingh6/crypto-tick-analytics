import json
import os
import sys

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import great_expectations as gx

ROOT = Path(__file__).resolve().parents[1]

SILVER_PATH = Path(
    os.getenv(
        "SILVER_PATH",
        str(ROOT / "data" / "silver")
    )
)

REPORT_PATH = ROOT / "quality" / "reports"

SYMBOLS = [
    "BTCUSDT",
    "ETHUSDT",
    "SOLUSDT",
    "BNBUSDT",
    "XRPUSDT"
]


def main():

    REPORT_PATH.mkdir(
        parents=True,
        exist_ok=True
    )

    files = list(SILVER_PATH.rglob("*.parquet"))

    if not files:
        print("ERROR: No Silver Parquet files found")
        return 1

    print(f"Reading Silver data from {SILVER_PATH}")

    df = pd.read_parquet(SILVER_PATH)

    print(f"Total records: {len(df)}")

    dataset = gx.from_pandas(df)

    # 1. Dataset must not be empty
    dataset.expect_table_row_count_to_be_between(
        min_value=1
    )

    # 2. Required columns
    required_columns = [
        "trade_id",
        "symbol",
        "price",
        "quantity",
        "event_time",
        "ingestion_time",
        "source",
        "is_buyer_maker"
    ]

    for column in required_columns:

        dataset.expect_column_to_exist(column)

    # 3. Null value checks
    for column in required_columns:

        dataset.expect_column_values_to_not_be_null(
            column
        )

    # 4. Valid cryptocurrency symbols
    dataset.expect_column_values_to_be_in_set(
        "symbol",
        SYMBOLS
    )

    # 5. Positive and finite prices
    dataset.expect_column_values_to_be_between(
        "price",
        min_value=0,
        max_value=sys.float_info.max,
        strict_min=True
    )

    # 6. Positive and finite quantity
    dataset.expect_column_values_to_be_between(
        "quantity",
        min_value=0,
        max_value=sys.float_info.max,
        strict_min=True
    )

    # 7. Valid trade ID
    dataset.expect_column_values_to_be_between(
        "trade_id",
        min_value=0
    )

    # 8. Valid data source
    dataset.expect_column_values_to_be_in_set(
        "source",
        ["binance", "simulator"]
    )

    # 9. Duplicate trade detection
    dataset.expect_compound_columns_to_be_unique(
        ["source", "symbol", "trade_id"]
    )

    # 10. Valid buyer-maker flag
    dataset.expect_column_values_to_be_in_set(
        "is_buyer_maker",
        [True, False]
    )

    # Execute validation
    result = dataset.validate(
        result_format="SUMMARY"
    )

    statistics = result.statistics

    report = {
        "validation_time": datetime.now(
            timezone.utc
        ).isoformat(),
        "total_records": len(df),
        "success": bool(result.success),
        "statistics": statistics,
        "results": result.to_json_dict()["results"]
    }

    report_file = REPORT_PATH / "latest_report.json"

    with open(report_file, "w") as file:

        json.dump(
            report,
            file,
            indent=4,
            default=str
        )

    print("\n" + "=" * 45)
    print("DATA QUALITY VALIDATION REPORT")
    print("=" * 45)

    print(f"Total records: {len(df)}")

    print(
        "Total expectations:",
        statistics["evaluated_expectations"]
    )

    print(
        "Passed:",
        statistics["successful_expectations"]
    )

    print(
        "Failed:",
        statistics["unsuccessful_expectations"]
    )

    print(
        "Success percentage:",
        statistics["success_percent"]
    )

    for check in result.results:

        status = "PASS" if check.success else "FAIL"

        print(
            status,
            check.expectation_config.expectation_type,
            check.expectation_config.kwargs.get(
                "column", ""
            )
        )

    print(f"\nReport saved: {report_file}")

    if not result.success:

        print("DATA QUALITY CHECK FAILED")
        return 1

    print("ALL DATA QUALITY CHECKS PASSED")
    return 0


if __name__ == "__main__":

    sys.exit(main())
