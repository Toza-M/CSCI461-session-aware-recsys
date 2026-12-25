"""Gold job: one readable label per product (written by Member 4 for Maya's data layer).

REES46 has NO product name column. The label is built only from fields that exist:

    brand (first letter upper case) · last part of category_code · latest price
    "Samsung · smartphone · $345"     brand + category + price
    "Notebook · $512"                 no brand: category (and price) only
    "Samsung · $345"                  no category: brand (and price) only
    "Product 1005115"                 no brand and no category
A price of 0 is left out of the label. Nothing is invented.

Reads /recsys/silver/events_clean (all days in silver). Describing a product is not a training
signal, so using every day is no leakage; the model inputs (gold_tables.py) keep their own
training window. "Latest price" = price of the product's most recent event.

Writes (CONTRACT.md section 3, contract 0.3):
  /recsys/gold/product_meta            Parquet  product_id, brand, category_code, price, label
  /recsys/export/product_meta/         one CSV file with a header, same columns, for the API
                                       (scripts/export_product_meta.sh copies it to
                                        data/product_meta/product_meta.csv)

No Python UDFs: everything is Spark SQL. Python 3.8 compatible.

Usage (inside spark-master):
  spark-submit /opt/spark-apps/product_meta.py
"""
from datalayer_common import HDFS_URI, SILVER_EVENTS, get_spark

GOLD_PRODUCT_META = HDFS_URI + "/recsys/gold/product_meta"
EXPORT_PRODUCT_META = HDFS_URI + "/recsys/export/product_meta"

LATEST_SQL = """
SELECT product_id, brand, category_code, price
FROM (
  SELECT product_id,
         NULLIF(TRIM(brand), '') AS brand,
         NULLIF(TRIM(category_code), '') AS category_code,
         price,
         ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY event_time DESC, price DESC) AS rn
  FROM silver
) t
WHERE rn = 1
"""

# format_number gives "1,029.50"; whole prices drop ".00" so 345.0 reads "$345".
LABEL_SQL = """
SELECT product_id, brand, category_code, price,
       CASE WHEN brand IS NULL AND category_code IS NULL
            THEN CONCAT('Product ', CAST(product_id AS STRING))
            ELSE CONCAT_WS(' · ',
                   CASE WHEN brand IS NOT NULL
                        THEN CONCAT(UPPER(SUBSTRING(brand, 1, 1)), SUBSTRING(brand, 2)) END,
                   CASE WHEN category_code IS NOT NULL THEN
                        CASE WHEN brand IS NULL
                             THEN CONCAT(UPPER(SUBSTRING(SUBSTRING_INDEX(category_code, '.', -1), 1, 1)),
                                         SUBSTRING(SUBSTRING_INDEX(category_code, '.', -1), 2))
                             ELSE SUBSTRING_INDEX(category_code, '.', -1) END END,
                   CASE WHEN price > 0
                        THEN CONCAT('$', REGEXP_REPLACE(FORMAT_NUMBER(price, 2), '\\\\.00$', '')) END)
       END AS label
FROM latest
"""


def main() -> None:
    spark = get_spark("gold-product-meta")
    spark.read.parquet(SILVER_EVENTS).createOrReplaceTempView("silver")
    spark.sql(LATEST_SQL).createOrReplaceTempView("latest")
    meta = spark.sql(LABEL_SQL).cache()

    meta.write.mode("overwrite").parquet(GOLD_PRODUCT_META)
    (meta.orderBy("product_id").coalesce(1).write.mode("overwrite")
         .option("header", True).option("quote", '"').option("escape", '"')
         .csv(EXPORT_PRODUCT_META))

    total = meta.count()
    no_brand = meta.filter("brand IS NULL").count()
    no_both = meta.filter("brand IS NULL AND category_code IS NULL").count()
    print("product_meta %10d products  %s" % (total, GOLD_PRODUCT_META))
    print("  without brand: %d (%.1f %%); without brand and category ('Product <id>'): %d (%.1f %%)"
          % (no_brand, 100.0 * no_brand / max(total, 1), no_both, 100.0 * no_both / max(total, 1)))
    print("  export (one CSV with header): %s" % EXPORT_PRODUCT_META)
    for row in meta.orderBy("product_id").limit(5).collect():
        print("  %-12s %s" % (row["product_id"], row["label"]))
    spark.stop()


if __name__ == "__main__":
    main()
