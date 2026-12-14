from .spark import create_spark


def main() -> None:
    spark = create_spark()
    try:
        result = spark.range(1, 4).selectExpr("sum(id) AS total").first()["total"]
        print(f"Spark local smoke OK: sum(1..3)={result}")
        if result != 6:
            raise RuntimeError(f"Resultado inesperado: {result}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
