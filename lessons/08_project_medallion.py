# Databricks notebook source
# =============================================================================
# LESSON 08 — FINAL PROJECT: a Bronze → Silver → Gold pipeline
# =============================================================================
#
# Everything comes together. You'll build the pipeline shape used in almost
# every Databricks project — the MEDALLION ARCHITECTURE:
#
#   BRONZE  raw data, exactly as received (+ when/where it came from)
#           -> never lose anything; you can always rebuild from here
#   SILVER  cleaned, typed, de-duplicated, standardised, joined
#           -> the "single source of truth" analysts trust
#   GOLD    business aggregates for dashboards and reports
#           -> small, fast, answers specific questions
#
# Data: lessons/data/retail/retail_dataset.csv     (304 orders, VERY messy)
#       lessons/data/retail/customer_dataset.json  (80 customers, messy)
#
# Skills used: L01 inspect · L02 clean · L03 joins · L04 windows (dedupe)
#              L05 SQL · L06/L07 bronze-layer habits
#
# Run on your Mac:   python3 lessons/08_project_medallion.py
#   -> layers are Parquet folders in lessons/output/lesson08/
# Run in Databricks: import this file, Run all. Nothing to upload: the raw
#   files are built into Cell 2 and written to your volume automatically.
#   -> layers are managed Delta tables: <catalog>.<schema>.l08_bronze_orders,
#      l08_silver_orders, l08_gold_monthly_category_revenue, ...

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup
# -----------------------------------------------------------------------------
import os
from pyspark.sql import SparkSession, Window, DataFrame
from pyspark.sql import functions as F

ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ

if not ON_DATABRICKS:
    spark = (SparkSession.builder.appName("Lesson08-Medallion")
             .master("local[*]").config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    HERE = os.path.dirname(os.path.abspath(__file__))
    DATA = os.path.join(HERE, "data", "retail")
    OUT = os.path.join(HERE, "output", "lesson08")
else:
    # Detect YOUR catalog/schema (same as Lessons 06–07).
    CATALOG = spark.sql("SELECT current_catalog()").first()[0]
    SCHEMA = spark.sql("SELECT current_schema()").first()[0]
    if CATALOG == "hive_metastore":
        DATA = "dbfs:/FileStore/course/retail"               # no Unity Catalog -> DBFS
    else:
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.course")
        DATA = f"/Volumes/{CATALOG}/{SCHEMA}/course/retail"
    print("Catalog:", CATALOG, "| Schema:", SCHEMA, "| Raw files go to:", DATA)

def save(df: DataFrame, layer: str, name: str) -> DataFrame:
    """Write a layer table and read it back (so later steps use the saved copy).
    Databricks: a managed Delta table, e.g. main.default.l08_silver_orders
    Your Mac:   a Parquet folder,      e.g. lessons/output/lesson08/silver/orders"""
    if ON_DATABRICKS:
        table = f"{CATALOG}.{SCHEMA}.l08_{layer}_{name}"
        (df.write.mode("overwrite")
           .option("overwriteSchema", "true")   # allow re-runs after you change columns
           .saveAsTable(table))
        saved = spark.table(table)
        where = table
    else:
        path = f"{OUT}/{layer}/{name}"
        df.write.mode("overwrite").parquet(path)
        saved = spark.read.parquet(path)
        where = path
    print(f"✅ {layer}.{name}: {saved.count()} rows  -> {where}")
    return saved

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — The raw files (built in, so Databricks needs no uploads)
# -----------------------------------------------------------------------------
# These are exact copies of lessons/data/retail/retail_dataset.csv and
# customer_dataset.json. In Databricks we write them into your volume as real
# files, so Bronze reads FILES — just like a real pipeline would.
# On your Mac the files already exist in lessons/data/retail/, so we skip this.
#
# Nothing to learn in this cell — scroll past the data to BRONZE.

RETAIL_CSV = r'''order_id,order_date,customer_id,customer_name,product_id,product_name,category,quantity,price,payment_type,order_status,returned
1001,2025-07-28,C004,Customer_4,P103,Denim Jean,Apparel,1,339.97,card,shipped,no
1002,2025-09-09,C054,Customer_54,P117,USB Cable,Accessories,1,$380.61,cash,completed,no
1003,2025-08-13,C059,Customer_59,P101,T-shirt XL,Apparel,3,278.26,card,completed,no
1004,11-Sep-2025,C013,Customer_13,P107,Charger,Accessories,3,$85.51,upi,completed,no
1005,24/08/2025,C035,Customer_35,P112,Backpack,Accessories,1,343.88,cash,cancelled,no
1006,09-16-2025,C028,Customer_28,P110,Watch,Accessories,3,$75.72,upi,cancelled,no
1007,27/07/2025,C064,Customer_64,P116, keyboard ,electronics,2,315.59,upi,cancelled,no
1008,2025-08-10,C069,Customer_69,P103,Denim Jean,Apparel,,$150.28,upi,delivered,no
1009,06/09/2025,C065,Customer_65,P109,Jeans,Apparel,-1,271.99,cash,cancelled,yes
1010,2025-09-18,C031,Customer_31,P109,jeans,Apparel,1,$47.4,card,cancelled,no
1011,03-Sep-2025,C070,Customer_70,P106,SmartPhone,Electronics,2,202.5,card,shipped,no
1012,2025-08-03,C001,Customer_1,P107,charger,Accessories,3,453.18,cash,shipped,no
1013,07-26-2025,C061,Customer_61,P107,Charger,Accessories,3,$180.38,upi,completed,no
1014,31-Jul-2025,C025,Customer_25,P106,SmartPhone,Electronics,3,234.0,card,completed,no
1015,09-13-2025,C022,Customer_22,P107,Charger,Accessories,,$451.71,cash,delivered,no
1016,2025-07-23,C063,Customer_63,P117,USB Cable,Accessories,3,$375.25,card,completed,no
1017,2025-08-04,C052,Customer_52,P107,charger,Accessories,2,$311.59,card,delivered,no
1018,2025-08-25,C010,Customer_10,P110,watch,Accessories,1,$41.26,card,delivered,no
1019,2025-09-17,C002,Customer_2,P116,Keyboard,Electronics,3,$469.77,card,delivered,no
1020,2025-09-12,C065,Customer_65,P108,T-Shirt L,Apparel,-1,$50.69,card,delivered,no
1021,2025-07-29,C010,Customer_10,P103,Denim Jean,Apparel,2,418.12,cash,completed,no
1022,17/09/2025,C053,Customer_53,P117,USB Cable,Accessories,1,432.98,card,delivered,no
1023,2025-08-13,C035,Customer_35,P107,Charger,Accessories,2,$430.0,card,shipped,no
1024,11-Sep-2025,C045,Customer_45,P108,T-Shirt L,Apparel,2,$469.92,card,completed,no
1025,2025-08-05,C015,Customer_15,P116,Keyboard,Electronics,3,$355.85,upi,shipped,no
1026,08-08-2025,C016,Customer_16,P110,Watch,accessories,3,166.46,cash,shipped,no
1027,30-Aug-2025,C027,Customer_27,P109,Jeans,Apparel,3,$235.17,card,completed,no
1028,2025-07-21,C040,Customer_40,P107,Charger,Accessories,2,$126.2,upi,returned,yes
1029,2025-09-06,C019,Customer_19,P107, Charger ,Accessories,2,$390.32,card,returned,yes
1030,09-18-2025,C068,Customer_68,P114,Adapter,Accessories,3,308.26,cash,shipped,no
1031,2025-08-17,C067,Customer_67,P108,T-Shirt L,Apparel,1,$358.2,card,shipped,no
1032,08-02-2025,C043,Customer_43,P113,Belt,Accessories,-1,197.79,upi,cancelled,no
1033,27/08/2025,C069,Customer_69,P113,Belt,Accessories,3,$246.67,upi,cancelled,no
1034,2025-08-31,C004,Customer_4,P117,USB Cable,Accessories,2,$46.55,cash,delivered,no
1035,2025-09-05,C033,Customer_33,P113,Belt,Accessories,3,$499.95,card,completed,no
1036,08-02-2025,C061,Customer_61,P104,Headphone,Electronics,3,351.24,upi,completed,no
1037,14/08/2025,C074,Customer_74,P109,Jeans,Apparel,2,42.62,upi,returned,yes
1038,24-Jul-2025,C045,Customer_45,P101,T-shirt XL,Apparel,2,$11.26,upi,cancelled,no
1039,08-19-2025,C079,Customer_79,P108,T-Shirt L,Apparel,1,220.61,cash,cancelled,no
1040,02-Aug-2025,C064,Customer_64,P100,T-Shirt XL,Apparel,2,$399.93,upi,completed,no
1041,08-20-2025,C031,Customer_31,P117,USB Cable,Accessories,2,$397.5,upi,returned,yes
1042,08-Aug-2025,C043,Customer_43,P117,USB Cable,Accessories,3,119.12,card,shipped,no
1043,01-Aug-2025,C077,Customer_77,P116,Keyboard,Electronics,,$117.6,upi,shipped,no
1044,08-07-2025,C063,Customer_63,P104, headphone ,Electronics,2,$241.96,card,completed,no
1045,2025-08-04,C073,Customer_73,P104,Headphone,Electronics,3,$281.25,cash,cancelled,no
1046,26/07/2025,C080,Customer_80,P118,jacket,Apparel,3,$314.63,card,shipped,yes
1047,2025-08-18,C037,Customer_37,P107,Charger,Accessories,3,345.26,card,cancelled,no
1048,27-Aug-2025,C010,Customer_10,P104,headphone,Electronics,2,$222.38,upi,returned,yes
1049,2025-08-03,C042,Customer_42,P113, Belt ,Accessories,1,499.79,cash,returned,yes
1050,07-25-2025,C056,Customer_56,P118,Jacket,Apparel,2,$177.24,cash,cancelled,no
1051,09-07-2025,C012,Customer_12,P114,Adapter,Accessories,,433.13,upi,cancelled,no
1051,09-07-2025,C012,Customer_12,P114,Adapter,Accessories,,433.13,upi,cancelled,no
1053,07-27-2025,C012,Customer_12,P113,Belt,Accessories,2,473.8,upi,delivered,no
1054,05/09/2025,C050,Customer_50,P104,Headphone,Electronics,3,$432.69,cash,completed,no
1055,08-10-2025,C020,Customer_20,P115,Mouse,Electronics,3,$230.4,cash,shipped,no
1056,30/08/2025,C050,Customer_50,P112,Backpack,Accessories,1,$250.19,cash,completed,no
1057,08-10-2025,C010,Customer_10,P104,Headphone,Electronics,2,326.67,cash,cancelled,no
1058,2025-07-26,C030,Customer_30,P109,Jeans,Apparel,1,224.62,cash,delivered,no
1059,13/08/2025,C022,Customer_22,P105,Headphones,Electronics,2,251.35,cash,completed,no
1060,08-08-2025,C057,Customer_57,P102,Sneakers,Shoes,2,$346.71,card,shipped,no
1061,2025-09-01,C051,Customer_51,P100,T-Shirt XL,Apparel,1,455.76,upi,delivered,no
1062,08-08-2025,C013,Customer_13,P104,Headphone,Electronics,2,$21.52,upi,cancelled,no
1063,08-05-2025,C065,Customer_65,P116,Keyboard,Electronics,2,$483.86,card,shipped,no
1064,20-Jul-2025,C072,Customer_72,P112,Backpack,Accessories,3,$270.6,cash,delivered,no
1065,07-24-2025,C042,Customer_42,P117,USB Cable,Accessories,1,$455.15,cash,cancelled,no
1066,07-29-2025,C070,Customer_70,P111,Socks,Apparel,2,329.19,card,delivered,no
1067,07-23-2025,C070,Customer_70,P111,Socks,Apparel,1,141.56,upi,shipped,no
1068,11/09/2025,C017,Customer_17,P107,Charger,Accessories,3,295.26,card,delivered,no
1069,20-Jul-2025,C015,Customer_15,P105, Headphones ,Electronics,1,$396.04,card,cancelled,no
1070,2025-09-18,C076,Customer_76,P116,keyboard,Electronics,3,364.99,card,completed,no
1071,2025-07-29,C010,Customer_10,P114,Adapter,Accessories,2,67.46,upi,returned,yes
1072,17/08/2025,C071,Customer_71,P103,Denim Jean,Apparel,2,209.84,cash,delivered,no
1073,26-Jul-2025,C012,Customer_12,P102,Sneakers,Shoes,2,406.83,upi,completed,no
1074,25/08/2025,C037,Customer_37,P101,T-shirt XL,Apparel,3,$81.59,cash,completed,no
1075,27-Aug-2025,C079,Customer_79,P119,Sunglasses,Accessories,2,$19.33,card,shipped,no
1076,08-15-2025,C012,Customer_12,P100,T-Shirt XL,Apparel,3,$173.74,upi,completed,no
1077,08-27-2025,C035,Customer_35,P102,Sneakers,Shoes,1,$210.02,cash,returned,yes
1078,18/09/2025,C077,Customer_77,P112,backpack,Accessories,2,384.84,upi,cancelled,no
1079,2025-08-16,C010,Customer_10,P111,Socks,Apparel,2,$232.58,upi,cancelled,no
1080,07-25-2025,C059,Customer_59,P119,Sunglasses,Accessories,2,$423.02,cash,delivered,no
1081,11/08/2025,C066,Customer_66,P116,Keyboard,Electronics,3,$121.95,card,shipped,no
1082,30-Aug-2025,C058,Customer_58,P118,Jacket,Apparel,2,432.8,upi,delivered,no
1083,2025-08-07,C058,Customer_58,P114,adapter,Accessories,2,324.11,cash,returned,yes
1084,19/08/2025,C074,Customer_74,P114,Adapter,Accessories,3,$479.07,card,returned,yes
1085,12-Aug-2025,C068,Customer_68,P114,Adapter,Accessories,3,196.77,upi,delivered,no
1086,29-Jul-2025,C020,Customer_20,P119,Sunglasses,Accessories,3,158.56,card,delivered,no
1087,2025-08-12,C012,Customer_12,P116,Keyboard,Electronics,2,$184.49,card,shipped,no
1088,22-Jul-2025,C070,Customer_70,P116,Keyboard,Electronics,1,438.81,upi,returned,yes
1089,17-Aug-2025,C047,Customer_47,P113,Belt,Accessories,2,377.43,card,delivered,no
1090,10/09/2025,C065,Customer_65,P112,Backpack,Accessories,2,$401.62,upi,completed,no
1091,09-11-2025,C035,Customer_35,P105,Headphones,Electronics,1,50.4,cash,completed,no
1091,09-11-2025,C035,Customer_35,P105,Headphones,Electronics,1,50.4,cash,completed,no
1093,08-24-2025,C003,Customer_3,P102,Sneakers,Shoes,2,$60.04,upi,returned,yes
1094,04/08/2025,C069,Customer_69,P119,sunglasses,Accessories,1,$149.18,upi,completed,no
1095,07-22-2025,C071,Customer_71,P116,keyboard,Electronics,,$490.61,card,delivered,no
1096,10/09/2025,C018,Customer_18,P110,watch,Accessories,1,416.04,card,completed,no
1097,08-14-2025,C006,Customer_6,P106,SmartPhone,Electronics,1,130.39,upi,delivered,no
1098,09-02-2025,C050,Customer_50,P114,Adapter,Accessories,2,186.84,card,cancelled,no
1099,08-27-2025,C042,Customer_42,P102,Sneakers,Shoes,2,$87.49,upi,cancelled,no
1100,2025-07-30,C047,Customer_47,P112,Backpack,Accessories,1,75.68,card,delivered,no
1101,25/08/2025,C048,Customer_48,P114,Adapter,Accessories,1,$267.08,card,shipped,no
1102,09-02-2025,C058,Customer_58,P108,T-Shirt L,Apparel,3,$104.09,cash,completed,no
1103,12/09/2025,C071,Customer_71,P102,Sneakers,Shoes,3,357.35,card,completed,no
1104,24/08/2025,C071,Customer_71,P111,Socks,Apparel,3,$307.91,cash,returned,yes
1105,01-Sep-2025,C041,Customer_41,P104,Headphone,Electronics,1,68.53,cash,returned,yes
1106,03/09/2025,C039,Customer_39,P104,Headphone,Electronics,2,176.28,card,returned,yes
1107,26/08/2025,C065,Customer_65,P102,Sneakers,Shoes,3,89.74,card,completed,no
1108,20-Aug-2025,C074,Customer_74,P106,SmartPhone,Electronics,2,$322.74,cash,cancelled,no
1109,03-Sep-2025,C044,Customer_44,P106,SmartPhone,Electronics,2,368.43,upi,returned,yes
1110,09-18-2025,C032,Customer_32,P114,adapter,Accessories,2,$432.76,upi,delivered,no
1110,09-18-2025,C032,Customer_32,P114,adapter,Accessories,2,$432.76,upi,delivered,no
1112,08-12-2025,C056,Customer_56,P103,denim jean,Apparel,3,$186.14,cash,completed,no
1113,14-Aug-2025,C079,Customer_79,P119,sunglasses,Accessories,1,$398.47,upi,returned,yes
1114,15/09/2025,C061,Customer_61,P110,Watch,Accessories,3,167.34,cash,returned,yes
1115,2025-08-10,C039,Customer_39,P118, Jacket ,Apparel,3,490.05,upi,completed,no
1116,19/08/2025,C074,Customer_74,P118,Jacket,Apparel,3,264.5,card,completed,no
1117,08-21-2025,C020,Customer_20,P113,Belt,Accessories,1,437.04,upi,delivered,no
1118,07-Sep-2025,C069,Customer_69,P114,Adapter,Accessories,1,$306.99,cash,delivered,no
1119,08-23-2025,C036,Customer_36,P117,USB Cable,Accessories,1,$448.4,cash,completed,no
1120,06-Aug-2025,C062,Customer_62,P108,T-Shirt L,Apparel,3,72.95,upi,shipped,no
1121,17/09/2025,C018,Customer_18,P103,denim jean,Apparel,1,206.42,cash,delivered,no
1122,22/07/2025,C069,Customer_69,P107,Charger,Accessories,2,211.85,cash,shipped,no
1123,10-Aug-2025,C039,Customer_39,P100,T-Shirt XL,Apparel,1,229.9,upi,cancelled,no
1124,07/08/2025,C024,Customer_24,P108,t-shirt l,Apparel,3,91.87,cash,completed,no
1125,06-Sep-2025,C001,Customer_1,P107,Charger,Accessories,-1,$477.25,upi,delivered,no
1126,07-Sep-2025,C065,Customer_65,P112,Backpack,Accessories,1,346.69,card,shipped,no
1127,10/09/2025,C061,Customer_61,P117,USB Cable,Accessories,3,382.12,cash,returned,yes
1128,23/08/2025,C071,Customer_71,P101,T-shirt XL,Apparel,3,86.45,upi,cancelled,no
1129,18-Aug-2025,C054,Customer_54,P116,Keyboard,Electronics,3,$363.02,card,completed,no
1130,07/09/2025,C061,Customer_61,P102,sneakers,Shoes,2,384.08,cash,cancelled,no
1131,22/08/2025,C016,Customer_16,P111,Socks,Apparel,,$365.29,card,delivered,no
1132,2025-08-01,C032,Customer_32,P107,Charger,Accessories,1,20.95,card,shipped,no
1133,03/08/2025,C032,Customer_32,P101,T-shirt XL,Apparel,1,378.42,upi,returned,yes
1134,31/08/2025,C031,Customer_31,P110,Watch,Accessories,3,$209.71,card,cancelled,no
1135,29-Jul-2025,C068,Customer_68,P112,Backpack,Accessories,2,191.35,upi,shipped,no
1136,02-Aug-2025,C068,Customer_68,P117,usb cable,Accessories,3,325.12,card,completed,no
1137,19/08/2025,C076,Customer_76,P106,SmartPhone,Electronics,-1,$435.39,card,completed,no
1138,07-Sep-2025,C051,Customer_51,P106,SmartPhone,Electronics,3,193.43,cash,cancelled,no
1139,13/09/2025,C048,Customer_48,P106, SmartPhone ,Electronics,3,$371.92,cash,delivered,no
1140,08-05-2025,C071,Customer_71,P115,Mouse,Electronics,2,483.42,card,shipped,no
1141,2025-09-18,C068,Customer_68,P101,t-shirt xl,Apparel,3,$383.35,card,completed,no
1142,08-23-2025,C062,Customer_62,P119, Sunglasses ,Accessories,1,10.87,upi,cancelled,no
1143,10-Sep-2025,C031,Customer_31,P104,Headphone,Electronics,3,$137.33,card,shipped,no
1144,2025-08-19,C012,Customer_12,P101,T-shirt XL,Apparel,3,320.19,cash,returned,yes
1145,09-14-2025,C030,Customer_30,P101,T-shirt XL,Apparel,3,139.19,upi,completed,no
1146,25/08/2025,C051,Customer_51,P104,Headphone,Electronics,2,285.51,upi,shipped,no
1147,24-Jul-2025,C007,Customer_7,P111,socks,Apparel,2,304.56,card,delivered,no
1148,2025-08-13,C056,Customer_56,P112,Backpack,Accessories,2,$387.22,card,cancelled,no
1149,12-Aug-2025,C012,Customer_12,P103,denim jean,Apparel,3,$55.6,cash,completed,no
1150,2025-09-07,C050,Customer_50,P110,watch,Accessories,3,363.8,card,cancelled,no
1151,2025-09-08,C056,Customer_56,P105,Headphones,Electronics,3,183.76,card,cancelled,no
1152,08-10-2025,C049,Customer_49,P119,Sunglasses,Accessories,2,408.66,upi,shipped,no
1153,08-06-2025,C074,Customer_74,P115,Mouse,Electronics,1,185.68,upi,returned,yes
1154,07-24-2025,C057,Customer_57,P106,SmartPhone,Electronics,1,$338.12,upi,cancelled,no
1155,09-02-2025,C069,Customer_69,P112,Backpack,Accessories,3,274.1,upi,completed,no
1156,08-30-2025,C006,Customer_6,P119,Sunglasses,Accessories,1,$483.57,cash,shipped,no
1157,26/08/2025,C048,Customer_48,P114,Adapter,Accessories,1,$175.76,card,shipped,no
1158,17-Aug-2025,C061,Customer_61,P111,socks,Apparel,2,$38.25,upi,completed,no
1159,18/08/2025,C071,Customer_71,P105,Headphones,Electronics,2,399.89,card,returned,yes
1160,2025-09-09,C028,Customer_28,P100,T-Shirt XL,Apparel,1,290.79,cash,completed,no
1161,11-Aug-2025,C050,Customer_50,P119,Sunglasses,Accessories,2,423.53,upi,returned,yes
1162,08-21-2025,C015,Customer_15,P109,Jeans,Apparel,3,$212.03,upi,shipped,no
1163,07-20-2025,C080,Customer_80,P114,adapter,Accessories,2,72.58,cash,cancelled,no
1164,23-Aug-2025,C029,Customer_29,P100,T-Shirt XL,Apparel,3,$88.26,upi,completed,no
1165,08-02-2025,C006,Customer_6,P117,USB Cable,Accessories,1,55.7,cash,delivered,no
1166,08-11-2025,C027,Customer_27,P107,Charger,Accessories,1,$87.16,upi,delivered,no
1167,2025-08-21,C038,Customer_38,P109,Jeans,Apparel,2,72.12,upi,shipped,no
1168,08-06-2025,C051,Customer_51,P107,Charger,Accessories,2,$190.71,upi,delivered,no
1169,07-25-2025,C001,Customer_1,P118,Jacket,Apparel,2,319.25,card,cancelled,no
1170,08-Sep-2025,C074,Customer_74,P117,usb cable,Accessories,2,447.61,card,completed,no
1171,14-Sep-2025,C026,Customer_26,P113,Belt,Accessories,2,83.69,card,delivered,no
1172,20/07/2025,C055,Customer_55,P107,Charger,Accessories,1,$241.02,card,delivered,no
1173,2025-07-26,C030,Customer_30,P102,Sneakers,Shoes,1,160.11,upi,shipped,no
1174,08-15-2025,C028,Customer_28,P111,Socks,Apparel,3,$430.68,upi,cancelled,no
1175,27-Aug-2025,C032,Customer_32,P102,Sneakers,Shoes,2,390.59,card,returned,yes
1176,2025-08-20,C031,Customer_31,P101,T-shirt XL,Apparel,1,266.5,cash,returned,yes
1177,05/08/2025,C010,Customer_10,P115,mouse,Electronics,3,$24.71,upi,returned,yes
1178,2025-08-08,C069,Customer_69,P117,USB Cable,Accessories,2,$258.1,upi,completed,no
1179,2025-08-28,C012,Customer_12,P107,Charger,Accessories,3,158.1,card,completed,no
1180,13-Sep-2025,C022,Customer_22,P108,T-Shirt L,Apparel,2,$367.8,cash,returned,yes
1180,13-Sep-2025,C022,Customer_22,P108,T-Shirt L,Apparel,2,$367.8,cash,returned,yes
1182,16/09/2025,C032,Customer_32,P100,t-shirt xl,Apparel,3,93.59,upi,cancelled,no
1183,2025-09-15,C074,Customer_74,P102,Sneakers,Shoes,1,93.78,cash,delivered,no
1184,05/09/2025,C026,Customer_26,P111,Socks,apparel,1,234.64,upi,returned,yes
1185,2025-09-11,C004,Customer_4,P113,Belt,Accessories,3,$475.74,cash,completed,no
1186,09-15-2025,C036,Customer_36,P104,headphone,Electronics,1,$351.92,upi,shipped,no
1187,09-17-2025,C031,Customer_31,P104,Headphone,Electronics,1,351.86,card,shipped,no
1188,07/09/2025,C041,Customer_41,P114,Adapter,Accessories,3,$228.7,cash,returned,yes
1189,23-Jul-2025,C032,Customer_32,P102,Sneakers,Shoes,2,133.78,upi,returned,yes
1190,03/08/2025,C016,Customer_16,P104,headphone,Electronics,1,$103.08,upi,returned,yes
1191,2025-07-28,C026,Customer_26,P102,Sneakers,Shoes,2,453.01,card,shipped,no
1192,31-Jul-2025,C055,Customer_55,P112,Backpack,Accessories,1,143.53,upi,delivered,no
1193,09/09/2025,C018,Customer_18,P112,Backpack,Accessories,3,317.22,cash,cancelled,no
1194,2025-08-03,C035,Customer_35,P112,Backpack,Accessories,3,448.4,cash,returned,yes
1195,2025-09-05,C035,Customer_35,P107,Charger,Accessories,2,383.2,cash,shipped,no
1196,25/08/2025,C004,Customer_4,P118,Jacket,Apparel,2,$283.74,upi,delivered,no
1197,28/08/2025,C068,Customer_68,P100,T-Shirt XL,Apparel,2,$404.19,card,completed,no
1198,09-18-2025,C047,Customer_47,P116,Keyboard,Electronics,3,$295.08,cash,cancelled,no
1199,07-31-2025,C046,Customer_46,P119,Sunglasses,Accessories,3,156.88,upi,cancelled,no
1200,09-17-2025,C079,Customer_79,P110,Watch,Accessories,1,74.62,upi,completed,no
1201,11-Aug-2025,C034,Customer_34,P100,T-Shirt XL,Apparel,2,394.57,card,cancelled,no
1202,07-30-2025,C074,Customer_74,P115,Mouse,Electronics,1,41.49,card,delivered,no
1203,2025-08-19,C044,Customer_44,P102,Sneakers,Shoes,1,218.51,card,delivered,no
1204,2025-07-26,C034,Customer_34,P117,USB Cable,Accessories,1,199.49,cash,completed,no
1205,07-25-2025,C027,Customer_27,P100,T-Shirt XL,Apparel,3,$422.67,cash,completed,no
1206,05/08/2025,C058,Customer_58,P105,headphones,Electronics,1,419.35,card,delivered,no
1207,08-23-2025,C050,Customer_50,P101,T-shirt XL,Apparel,3,$288.49,card,returned,yes
1208,31/07/2025,C019,Customer_19,P119,sunglasses,Accessories,3,486.22,cash,shipped,no
1209,09-Aug-2025,C012,Customer_12,P102,Sneakers,Shoes,,262.25,upi,returned,yes
1210,2025-09-18,C019,Customer_19,P104,Headphone,Electronics,3,462.84,cash,cancelled,no
1211,09-01-2025,C036,Customer_36,P105,Headphones,Electronics,3,24.2,cash,delivered,no
1212,13/09/2025,C063,Customer_63,P108,T-Shirt L,Apparel,2,71.52,upi,cancelled,no
1213,2025-09-10,C063,Customer_63,P113,Belt,Accessories,1,$260.06,upi,returned,yes
1214,12/08/2025,C032,Customer_32,P101,t-shirt xl,Apparel,1,140.62,upi,completed,no
1215,11-Sep-2025,C076,Customer_76,P115,Mouse,Electronics,1,375.74,upi,shipped,no
1216,2025-09-07,C066,Customer_66,P113,belt,Accessories,1,$239.68,cash,returned,yes
1217,18-Aug-2025,C055,Customer_55,P108,T-Shirt L,Apparel,3,$113.01,card,completed,no
1218,2025-08-19,C078,Customer_78,P119,Sunglasses,Accessories,3,$171.46,upi,delivered,no
1219,2025-09-04,C052,Customer_52,P119,Sunglasses,Accessories,2,329.42,upi,completed,no
1220,18-Sep-2025,C069,Customer_69,P107,Charger,Accessories,1,256.12,cash,completed,no
1221,03-Aug-2025,C043,Customer_43,P105,Headphones,Electronics,2,213.13,card,cancelled,no
1222,13-Aug-2025,C025,Customer_25,P115,Mouse,Electronics,2,209.49,cash,returned,yes
1223,31-Jul-2025,C011,Customer_11,P105,Headphones,Electronics,1,$319.08,upi,shipped,no
1224,2025-07-20,C052,Customer_52,P113,Belt,Accessories,3,269.22,card,completed,no
1225,26-Aug-2025,C040,Customer_40,P111,socks,Apparel,3,87.67,upi,returned,yes
1226,06/09/2025,C044,Customer_44,P104,Headphone,Electronics,-1,86.62,card,shipped,no
1227,2025-08-23,C049,Customer_49,P101,T-shirt XL,Apparel,1,$298.99,upi,completed,no
1228,08-08-2025,C027,Customer_27,P104,Headphone,Electronics,1,332.52,cash,completed,no
1228,08-08-2025,C027,Customer_27,P104,Headphone,Electronics,1,332.52,cash,completed,no
1230,2025-07-29,C015,Customer_15,P102,Sneakers,Shoes,3,$390.87,card,cancelled,no
1231,01-Sep-2025,C006,Customer_6,P105,Headphones,Electronics,1,$215.87,card,shipped,no
1232,08-14-2025,C048,Customer_48,P102,Sneakers,Shoes,2,$481.34,upi,shipped,no
1233,09-09-2025,C014,Customer_14,P105,Headphones,Electronics,3,$94.72,upi,shipped,no
1234,13/09/2025,C034,Customer_34,P102, Sneakers ,Shoes,3,489.06,upi,completed,no
1235,2025-08-28,C020,Customer_20,P112,Backpack,Accessories,2,10.76,card,completed,no
1236,10/09/2025,C029,Customer_29,P116,Keyboard,Electronics,2,$44.02,cash,delivered,no
1237,25-Jul-2025,C005,Customer_5,P113, Belt ,Accessories,2,445.6,cash,completed,no
1238,2025-08-17,C061,Customer_61,P119,Sunglasses,Accessories,,53.23,cash,delivered,no
1239,2025-08-15,C018,Customer_18,P115,Mouse,Electronics,1,$130.87,cash,shipped,no
1240,31/08/2025,C016,Customer_16,P118,Jacket,Apparel,2,$482.11,upi,cancelled,no
1241,27-Aug-2025,C017,Customer_17,P105,headphones,Electronics,1,$254.53,cash,cancelled,no
1242,08-Aug-2025,C078,Customer_78,P113,Belt,Accessories,3,357.38,upi,delivered,no
1243,2025-09-03,C065,Customer_65,P105,Headphones,Electronics,3,381.58,cash,returned,yes
1244,2025-08-31,C014,Customer_14,P116,keyboard,Electronics,2,103.95,card,completed,no
1245,24/08/2025,C014,Customer_14,P114,Adapter,Accessories,3,372.49,cash,completed,no
1246,08-01-2025,C071,Customer_71,P110,watch,Accessories,3,415.84,upi,returned,yes
1247,2025-07-31,C023,Customer_23,P114,Adapter,Accessories,3,$191.71,cash,completed,no
1248,28-Aug-2025,C077,Customer_77,P110,watch,Accessories,2,247.82,upi,shipped,no
1249,14/09/2025,C069,Customer_69,P117,USB Cable,accessories,3,$333.35,upi,cancelled,no
1250,16/09/2025,C058,Customer_58,P111,Socks,Apparel,1,479.65,cash,delivered,no
1250,16/09/2025,C058,Customer_58,P111,Socks,Apparel,1,479.65,cash,delivered,no
1252,09-13-2025,C027,Customer_27,P102,Sneakers,Shoes,3,$418.65,cash,completed,no
1253,2025-08-24,C010,Customer_10,P102,sneakers,shoes,3,$289.61,cash,cancelled,no
1254,2025-09-02,C009,Customer_9,P119,Sunglasses,Accessories,3,182.06,card,delivered,no
1254,2025-09-02,C009,Customer_9,P119,Sunglasses,Accessories,3,182.06,card,delivered,no
1256,08-27-2025,C019,Customer_19,P117, usb cable ,Accessories,3,270.89,cash,shipped,no
1257,2025-07-31,C079,Customer_79,P107,Charger,Accessories,3,426.44,card,delivered,no
1258,26-Jul-2025,C046,Customer_46,P110,watch,Accessories,3,311.66,upi,delivered,no
1259,08-03-2025,C022,Customer_22,P113,belt,Accessories,2,$141.96,cash,cancelled,no
1260,28/07/2025,C011,Customer_11,P119,Sunglasses,Accessories,1,135.3,upi,completed,no
1261,08-23-2025,C071,Customer_71,P101,T-shirt XL,Apparel,3,$328.68,upi,delivered,no
1262,28/08/2025,C031,Customer_31,P100,T-Shirt XL,Apparel,3,$379.82,upi,shipped,no
1263,22/07/2025,C030,Customer_30,P115,mouse,Electronics,1,261.35,card,delivered,no
1264,08-30-2025,C075,Customer_75,P108,T-Shirt L,Apparel,2,185.82,card,returned,yes
1265,17/08/2025,C078,Customer_78,P115,mouse,Electronics,1,118.85,cash,returned,yes
1266,02/08/2025,C015,Customer_15,P110,Watch,Accessories,3,$325.39,card,shipped,no
1267,2025-08-25,C024,Customer_24,P108,T-Shirt L,Apparel,1,439.86,cash,returned,yes
1268,07/09/2025,C077,Customer_77,P113,belt,Accessories,2,313.49,upi,returned,yes
1269,09-01-2025,C026,Customer_26,P100,T-Shirt XL,Apparel,3,414.12,card,returned,yes
1270,09-18-2025,C078,Customer_78,P104, Headphone ,Electronics,1,$263.41,cash,cancelled,no
1271,07/09/2025,C013,Customer_13,P118,Jacket,Apparel,2,$455.49,card,completed,no
1272,08-09-2025,C049,Customer_49,P100,T-Shirt XL,Apparel,3,$184.32,cash,returned,yes
1273,31-Jul-2025,C053,Customer_53,P106,SmartPhone,Electronics,3,$281.75,cash,shipped,no
1274,2025-08-10,C013,Customer_13,P105,Headphones,Electronics,,84.57,card,shipped,no
1275,09-17-2025,C011,Customer_11,P111,Socks,Apparel,1,308.91,upi,cancelled,no
1276,22/08/2025,C025,Customer_25,P109,jeans,Apparel,1,309.52,card,delivered,no
1277,25-Jul-2025,C002,Customer_2,P116,Keyboard,Electronics,2,364.44,card,returned,yes
1278,2025-08-24,C034,Customer_34,P100,T-Shirt XL,Apparel,2,$254.07,upi,returned,yes
1279,08-18-2025,C032,Customer_32,P115,Mouse,Electronics,2,448.78,upi,shipped,no
1280,04-Aug-2025,C069,Customer_69,P116,keyboard,Electronics,1,51.04,cash,delivered,no
1281,04-Aug-2025,C064,Customer_64,P106,SmartPhone,Electronics,1,$107.36,card,completed,no
1282,08-09-2025,C006,Customer_6,P117,USB Cable,Accessories,1,449.57,upi,delivered,no
1282,08-09-2025,C006,Customer_6,P117,USB Cable,Accessories,1,449.57,upi,delivered,no
1284,28-Aug-2025,C049,Customer_49,P106,SmartPhone,Electronics,2,$97.64,cash,shipped,no
1285,25/08/2025,C036,Customer_36,P112,Backpack,accessories,2,408.02,card,shipped,no
1286,29-Aug-2025,C064,Customer_64,P113,belt,Accessories,2,$393.74,card,shipped,no
1287,24-Aug-2025,C043,Customer_43,P114,Adapter,Accessories,3,$175.35,card,returned,yes
1288,09-07-2025,C046,Customer_46,P109,Jeans,Apparel,1,$445.37,card,delivered,no
1289,30-Aug-2025,C021,Customer_21,P102,Sneakers,Shoes,2,356.66,upi,returned,yes
1290,2025-09-18,C017,Customer_17,P100,T-Shirt XL,Apparel,2,$109.23,upi,completed,no
1291,09-14-2025,C080,Customer_80,P108,T-Shirt L,Apparel,1,$158.14,upi,shipped,no
1292,08-06-2025,C060,Customer_60,P115,Mouse,Electronics,2,71.88,upi,returned,yes
1293,17-Aug-2025,C062,Customer_62,P111,Socks,Apparel,-1,$186.06,card,delivered,no
1294,07/08/2025,C039,Customer_39,P115,mouse,Electronics,2,399.4,cash,shipped,no
1295,06-Sep-2025,C011,Customer_11,P108,T-Shirt L,Apparel,1,145.92,card,shipped,no
1295,06-Sep-2025,C011,Customer_11,P108,T-Shirt L,Apparel,1,145.92,card,shipped,no
1297,20-Aug-2025,C044,Customer_44,P106,SmartPhone,Electronics,1,234.52,card,delivered,no
1298,07/09/2025,C049,Customer_49,P108,T-Shirt L,Apparel,1,195.47,cash,completed,no
1299,2025-09-05,C042,Customer_42,P109,Jeans,Apparel,3,130.39,card,completed,no
1300,07-22-2025,C016,Customer_16,P118,Jacket,Apparel,2,$345.76,card,returned,yes
2001,2025-08-01,C001,Alice,P100,T-shirt XL,Apparel,2,$19.99,card,Completed,no
2002,01/08/2025,C002,Bob,P101,tshirt xl,apparel,1,19.99,cash,completed,No
2003,3-Aug-2025,C004,David,P103,denim jean,Apparel,2,$39.00,card,CANCELLED,no
2004,2025-08-07,C008,Harry,P107,Charger,Accessories,2,9.99,cash,Completed,no
'''

CUSTOMERS_JSON = r'''{"customer_id":"C001","gender":"M","age":35.0,"city":"Delhi","loyalty_tier":"Gold","signup_date":"01-Apr-2020"}
{"customer_id":"C002","gender":null,"age":39.0,"city":" Gurgaon","loyalty_tier":"silver","signup_date":"14\/11\/2023"}
{"customer_id":"C003","gender":"F","age":null,"city":"Kolkata","loyalty_tier":"Silver","signup_date":"2022\/09\/13"}
{"customer_id":"C004","gender":"Male","age":null,"city":"BENGALURU","loyalty_tier":null,"signup_date":"2017-02-21"}
{"customer_id":"C005","gender":"Male","age":19.0,"city":"Pune","loyalty_tier":"PLATINUM","signup_date":"2022\/06\/06"}
{"customer_id":"C006","gender":"f","age":37.0,"city":"Hyderabad","loyalty_tier":null,"signup_date":"27-Apr-2018"}
{"customer_id":"C007","gender":"M","age":50.0,"city":"Kolkata","loyalty_tier":null,"signup_date":"2021\/11\/02"}
{"customer_id":"C008","gender":null,"age":59.0,"city":"Bangalore","loyalty_tier":"Silver","signup_date":"17-Jun-2021"}
{"customer_id":"C009","gender":"F","age":22.0,"city":"BENGALURU","loyalty_tier":null,"signup_date":"06-May-2020"}
{"customer_id":"C010","gender":"M","age":58.0,"city":"Hyderabad","loyalty_tier":"Gold","signup_date":"12\/12\/2019"}
{"customer_id":"C011","gender":"m","age":21.0,"city":"delhi","loyalty_tier":"gold","signup_date":"19\/07\/2021"}
{"customer_id":"C012","gender":"female","age":52.0,"city":"Noida","loyalty_tier":"PLATINUM","signup_date":"2021-03-04"}
{"customer_id":"C013","gender":"M","age":34.0,"city":null,"loyalty_tier":"silver","signup_date":"06-Sep-2023"}
{"customer_id":"C014","gender":"m","age":-1.0,"city":"mumbai","loyalty_tier":"Silver","signup_date":"21-Sep-2021"}
{"customer_id":"C015","gender":"Male","age":68.0,"city":" Gurgaon","loyalty_tier":"PLATINUM","signup_date":"2016\/10\/27"}
{"customer_id":"C016","gender":"M","age":48.0,"city":"Mumbai","loyalty_tier":"silver","signup_date":"23-Aug-2020"}
{"customer_id":"C017","gender":"M","age":44.0,"city":"Delhi","loyalty_tier":"Platinum","signup_date":"04\/03\/2020"}
{"customer_id":"C018","gender":"Male","age":66.0,"city":" Gurgaon","loyalty_tier":"PLATINUM","signup_date":"10-Jan-2022"}
{"customer_id":"C019","gender":"F","age":36.0,"city":null,"loyalty_tier":"PLATINUM","signup_date":"18\/02\/2020"}
{"customer_id":"C020","gender":"female","age":58.0,"city":"Bangalore","loyalty_tier":"PLATINUM","signup_date":"2020-11-05"}
{"customer_id":"C021","gender":"F","age":-1.0,"city":"Noida","loyalty_tier":null,"signup_date":"2019\/05\/29"}
{"customer_id":"C022","gender":"M","age":51.0,"city":" Gurgaon","loyalty_tier":"Platinum","signup_date":"2019-11-08"}
{"customer_id":"C023","gender":"female","age":54.0,"city":"Hyderabad","loyalty_tier":"Silver","signup_date":"18\/01\/2019"}
{"customer_id":"C024","gender":"Female","age":20.0,"city":" Gurgaon","loyalty_tier":"Silver","signup_date":"18\/03\/2018"}
{"customer_id":"C025","gender":"M","age":23.0,"city":"mumbai","loyalty_tier":"silver","signup_date":"09-Dec-2016"}
{"customer_id":"C026","gender":"female","age":69.0,"city":" Gurgaon","loyalty_tier":"Platinum","signup_date":"2021\/06\/05"}
{"customer_id":"C027","gender":"m","age":54.0,"city":"Lucknow","loyalty_tier":null,"signup_date":"2019\/10\/26"}
{"customer_id":"C028","gender":"Female","age":57.0,"city":"delhi","loyalty_tier":"Gold","signup_date":"2022\/09\/28"}
{"customer_id":"C029","gender":null,"age":21.0,"city":"Hyderabad","loyalty_tier":null,"signup_date":"2020\/01\/22"}
{"customer_id":"C030","gender":null,"age":39.0,"city":null,"loyalty_tier":"Bronze","signup_date":"2018\/01\/10"}
{"customer_id":"C031","gender":"M","age":34.0,"city":"Lucknow","loyalty_tier":"Platinum","signup_date":"2022\/04\/08"}
{"customer_id":"C032","gender":null,"age":null,"city":"Pune","loyalty_tier":"Silver","signup_date":"23-Dec-2018"}
{"customer_id":"C033","gender":"M","age":42.0,"city":"Pune","loyalty_tier":"Silver","signup_date":"21-Mar-2021"}
{"customer_id":"C034","gender":"Female","age":46.0,"city":"mumbai","loyalty_tier":"silver","signup_date":"2018\/10\/14"}
{"customer_id":"C035","gender":"female","age":39.0,"city":"Mumbai","loyalty_tier":"Platinum","signup_date":"2017-05-20"}
{"customer_id":"C036","gender":"m","age":48.0,"city":" Gurgaon","loyalty_tier":"Gold","signup_date":"10\/04\/2021"}
{"customer_id":"C037","gender":null,"age":32.0,"city":"mumbai","loyalty_tier":"Gold","signup_date":"13-Mar-2021"}
{"customer_id":"C038","gender":"M","age":62.0,"city":"Delhi","loyalty_tier":"gold","signup_date":"13\/03\/2019"}
{"customer_id":"C039","gender":"m","age":18.0,"city":"Noida","loyalty_tier":"Platinum","signup_date":"2018-03-22"}
{"customer_id":"C040","gender":"f","age":51.0,"city":"Lucknow","loyalty_tier":"Bronze","signup_date":"2019\/05\/25"}
{"customer_id":"C041","gender":"male","age":24.0,"city":"Noida","loyalty_tier":"gold","signup_date":"2018-03-10"}
{"customer_id":"C042","gender":"m","age":25.0,"city":"Mumbai","loyalty_tier":"PLATINUM","signup_date":"2023\/05\/03"}
{"customer_id":"C043","gender":"female","age":30.0,"city":"Chennai","loyalty_tier":"Bronze","signup_date":"02\/06\/2016"}
{"customer_id":"C044","gender":"Female","age":null,"city":"Mumbai","loyalty_tier":"Gold","signup_date":"15-Aug-2020"}
{"customer_id":"C045","gender":"female","age":null,"city":"Chennai","loyalty_tier":"PLATINUM","signup_date":"02-Nov-2023"}
{"customer_id":"C046","gender":"F","age":59.0,"city":"Lucknow","loyalty_tier":"silver","signup_date":"2018-05-18"}
{"customer_id":"C047","gender":null,"age":44.0,"city":"Chennai","loyalty_tier":"PLATINUM","signup_date":"19\/05\/2020"}
{"customer_id":"C048","gender":"m","age":null,"city":"Noida","loyalty_tier":"Gold","signup_date":"20\/03\/2019"}
{"customer_id":"C049","gender":"male","age":26.0,"city":"Delhi","loyalty_tier":null,"signup_date":"2019-12-16"}
{"customer_id":"C050","gender":"male","age":31.0,"city":"Kolkata","loyalty_tier":"Gold","signup_date":"2017-03-09"}
{"customer_id":"C051","gender":null,"age":31.0,"city":"Kolkata","loyalty_tier":"Platinum","signup_date":"11\/09\/2020"}
{"customer_id":"C052","gender":"male","age":28.0,"city":null,"loyalty_tier":"Silver","signup_date":"2019-09-17"}
{"customer_id":"C053","gender":"Male","age":30.0,"city":"delhi","loyalty_tier":"PLATINUM","signup_date":"2016-09-01"}
{"customer_id":"C054","gender":"F","age":26.0,"city":"delhi","loyalty_tier":"Gold","signup_date":"2020\/01\/10"}
{"customer_id":"C055","gender":"Female","age":45.0,"city":"Hyderabad","loyalty_tier":"Platinum","signup_date":"2017-01-01"}
{"customer_id":"C056","gender":"f","age":68.0,"city":"Chennai","loyalty_tier":"Gold","signup_date":"2016-08-25"}
{"customer_id":"C057","gender":"Male","age":26.0,"city":" Gurgaon","loyalty_tier":"Gold","signup_date":"12-Oct-2022"}
{"customer_id":"C058","gender":"m","age":41.0,"city":"delhi","loyalty_tier":"Platinum","signup_date":"2020-09-03"}
{"customer_id":"C059","gender":"f","age":18.0,"city":null,"loyalty_tier":"silver","signup_date":"2021-09-05"}
{"customer_id":"C060","gender":"f","age":null,"city":"BENGALURU","loyalty_tier":"Platinum","signup_date":"03-Nov-2022"}
{"customer_id":"C061","gender":"male","age":65.0,"city":" Gurgaon","loyalty_tier":"Bronze","signup_date":"2020-06-22"}
{"customer_id":"C062","gender":"Female","age":67.0,"city":"Noida","loyalty_tier":"gold","signup_date":"30\/04\/2023"}
{"customer_id":"C063","gender":"m","age":null,"city":"BENGALURU","loyalty_tier":"Gold","signup_date":"05\/01\/2023"}
{"customer_id":"C064","gender":"Female","age":63.0,"city":"mumbai","loyalty_tier":"Silver","signup_date":"2019-01-12"}
{"customer_id":"C065","gender":"Male","age":41.0,"city":"Bangalore","loyalty_tier":"gold","signup_date":"2020-08-09"}
{"customer_id":"C066","gender":"f","age":25.0,"city":"delhi","loyalty_tier":"Silver","signup_date":"12-Sep-2019"}
{"customer_id":"C067","gender":"f","age":23.0,"city":"Lucknow","loyalty_tier":"Silver","signup_date":"2022-12-11"}
{"customer_id":"C068","gender":"male","age":40.0,"city":"delhi","loyalty_tier":"Platinum","signup_date":"2017\/06\/25"}
{"customer_id":"C069","gender":"M","age":18.0,"city":null,"loyalty_tier":"PLATINUM","signup_date":"2017-06-15"}
{"customer_id":"C070","gender":"F","age":67.0,"city":"Kolkata","loyalty_tier":"gold","signup_date":"2016-09-22"}
{"customer_id":"C071","gender":"Male","age":54.0,"city":"Mumbai","loyalty_tier":"Bronze","signup_date":"25-Jun-2019"}
{"customer_id":"C072","gender":"female","age":19.0,"city":"delhi","loyalty_tier":"Platinum","signup_date":"16-Jun-2019"}
{"customer_id":"C073","gender":"Female","age":45.0,"city":"Delhi","loyalty_tier":"Platinum","signup_date":"2017-11-27"}
{"customer_id":"C074","gender":"female","age":46.0,"city":"mumbai","loyalty_tier":"Bronze","signup_date":"2020\/06\/29"}
{"customer_id":"C075","gender":"female","age":31.0,"city":"Delhi","loyalty_tier":null,"signup_date":"24-Jun-2016"}
{"customer_id":"C076","gender":"M","age":59.0,"city":" Gurgaon","loyalty_tier":"Silver","signup_date":"2024-01-03"}
{"customer_id":"C077","gender":"m","age":57.0,"city":"Kolkata","loyalty_tier":"silver","signup_date":"04\/06\/2023"}
{"customer_id":"C078","gender":"m","age":24.0,"city":"Delhi","loyalty_tier":"Gold","signup_date":"03\/06\/2018"}
{"customer_id":"C079","gender":"F","age":37.0,"city":"Hyderabad","loyalty_tier":"PLATINUM","signup_date":"30-Nov-2023"}
{"customer_id":"C080","gender":"f","age":51.0,"city":"Lucknow","loyalty_tier":"Silver","signup_date":"10\/01\/2016"}
'''

if ON_DATABRICKS:
    dbutils.fs.put(f"{DATA}/retail_dataset.csv", RETAIL_CSV, overwrite=True)       # noqa: F821
    dbutils.fs.put(f"{DATA}/customer_dataset.json", CUSTOMERS_JSON, overwrite=True) # noqa: F821
    print("Raw files written:", [f.name for f in dbutils.fs.ls(DATA)])               # noqa: F821

# COMMAND ----------

# =============================================================================
# BRONZE — land the raw data, change NOTHING
# =============================================================================
# Without inferSchema, CSV columns are all strings: exactly what we want here.
# JSON keeps its own types, but we still don't clean anything in bronze.
# We only ADD metadata columns (prefixed with _ so they're clearly not data).

def add_ingest_metadata(df):
    return (df.withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source_file", F.col("_metadata.file_name")))

bronze_orders = save(
    add_ingest_metadata(spark.read.option("header", True).csv(f"{DATA}/retail_dataset.csv")),
    "bronze", "orders")
bronze_customers = save(
    add_ingest_metadata(spark.read.json(f"{DATA}/customer_dataset.json")),
    "bronze", "customers")

# COMMAND ----------

# -----------------------------------------------------------------------------
# PROFILE before cleaning — you can't fix what you haven't looked at
# -----------------------------------------------------------------------------
# PREDICT: what problems will you find in each column?

for c in ["order_date", "price", "quantity", "category", "order_status", "returned"]:
    print(f"--- {c}")
    bronze_orders.groupBy(c).count().orderBy(F.desc("count")).show(6, truncate=False)

# What you should spot:
#   order_date : FOUR formats! 2025-09-18 | 09-18-2025 | 24/08/2025 | 31-Jul-2025
#                Careful: hyphen dates are MONTH-first (09-18), slash dates are
#                DAY-first (24/08). We checked: no hyphen date has a first part
#                > 12, and no slash date has a second part > 12.
#   price      : "$380.61" vs "339.97"
#   quantity   : blanks and -1
#   category / order_status : mixed case ("accessories", "CANCELLED")
#   returned   : "no", "No", "yes"
#   + 9 order_ids appear twice (Lesson 04)

# COMMAND ----------

# =============================================================================
# SILVER — clean, type, standardise, de-duplicate
# =============================================================================
# Each cleaning rule is a small, named function. Why?
#   * readable: the pipeline reads like a list of business rules
#   * testable: you can unit-test parse_multi_format_date on its own
#   * reusable: customers need the same date logic

def parse_multi_format_date(col_name, formats):
    """Try each format in order; keep the first one that parses (else NULL).
    F.coalesce returns the first non-null argument."""
    return F.coalesce(*[F.try_to_date(F.trim(F.col(col_name)), fmt) for fmt in formats])

ORDER_DATE_FORMATS = ["yyyy-MM-dd", "MM-dd-yyyy", "dd/MM/yyyy", "d-MMM-yyyy"]

def clean_orders(df):
    dedupe = Window.partitionBy("order_id").orderBy(F.col("_ingested_at").desc(), "product_id")
    return (
        df
        # --- types
        .withColumn("order_id", F.col("order_id").try_cast("int"))
        .withColumn("order_date", parse_multi_format_date("order_date", ORDER_DATE_FORMATS))
        .withColumn("price", F.regexp_replace("price", r"[$,]", "").try_cast("double"))
        .withColumn("quantity", F.col("quantity").try_cast("int"))
        # --- business rules
        .withColumn("quantity", F.when(F.col("quantity") > 0, F.col("quantity")))
        .withColumn("price", F.when(F.col("price") > 0, F.col("price")))
        # --- standardise text
        .withColumn("category", F.initcap(F.trim("category")))
        .withColumn("product_name", F.initcap(F.trim("product_name")))
        .withColumn("payment_type", F.lower(F.trim("payment_type")))
        .withColumn("order_status", F.lower(F.trim("order_status")))
        .withColumn("is_returned", F.lower(F.trim("returned")) == "yes")
        # --- derived
        .withColumn("amount", F.round(F.col("quantity") * F.col("price"), 2))
        .withColumn("order_month", F.date_format("order_date", "yyyy-MM"))
        # --- de-duplicate (Lesson 04 pattern)
        .withColumn("_rn", F.row_number().over(dedupe))
        .filter("_rn = 1")
        # --- tidy
        .drop("_rn", "returned", "customer_name")   # name lives in customers
        .dropna(subset=["order_id", "customer_id"])
    )

CITY_FIXES = {"Bangalore": "Bengaluru"}
SIGNUP_FORMATS = ["yyyy-MM-dd", "yyyy/MM/dd", "dd/MM/yyyy", "d-MMM-yyyy"]

def clean_customers(df):
    g = F.lower(F.trim("gender"))
    return (
        df
        .withColumn("gender", F.when(g.isin("m", "male"), "M")
                               .when(g.isin("f", "female"), "F"))
        .withColumn("age", F.when(F.col("age").between(0, 120), F.col("age").cast("int")))
        .withColumn("city", F.initcap(F.trim("city")))
        .replace(CITY_FIXES, subset=["city"])
        .withColumn("loyalty_tier", F.coalesce(F.initcap(F.trim("loyalty_tier")), F.lit("Unknown")))
        .withColumn("signup_date", parse_multi_format_date("signup_date", SIGNUP_FORMATS))
        .dropDuplicates(["customer_id"])
    )

silver_orders = save(clean_orders(bronze_orders), "silver", "orders")
silver_customers = save(clean_customers(bronze_customers), "silver", "customers")

# COMMAND ----------

# -----------------------------------------------------------------------------
# DATA QUALITY CHECKS — make the pipeline FAIL LOUDLY on bad data
# -----------------------------------------------------------------------------
# A pipeline that silently produces wrong numbers is worse than one that
# crashes. Write your expectations as checks. (In Databricks DLT these are
# called EXPECTATIONS — see the appendix at the bottom.)

def check(name, bad_rows_df, max_allowed=0):
    n = bad_rows_df.count()
    status = "PASS" if n <= max_allowed else "FAIL"
    print(f"[{status}] {name}: {n} bad rows (allowed {max_allowed})")
    if status == "FAIL":
        bad_rows_df.show(5)
        raise ValueError(f"Data quality check failed: {name}")

check("order_id is unique",
      silver_orders.groupBy("order_id").count().filter("count > 1"))
check("every order_date parsed",
      silver_orders.filter(F.col("order_date").isNull()))
check("order dates within Jul–Sep 2025",
      silver_orders.filter(~F.col("order_date").between("2025-07-01", "2025-09-30")))
check("every order has a known customer",
      silver_orders.join(silver_customers, "customer_id", "left_anti"))
# Some quantities were blank/-1 — we ACCEPT a few, but not too many.
# True story: this check was first written with a 5% limit and FAILED —
# 16 of 295 orders (5.4%) have no usable quantity. The check did its job:
# it stopped the pipeline and made a human decide. We (the "business")
# decided up to 10% is acceptable for this dataset. Try setting it back to
# 0.05 to watch it fail.
check("orders missing amount (<= 10% allowed)",
      silver_orders.filter(F.col("amount").isNull()),
      max_allowed=int(0.10 * silver_orders.count()))

print("\nCategories after cleaning:")
silver_orders.groupBy("category").count().orderBy("category").show()

# COMMAND ----------

# =============================================================================
# GOLD — answer business questions
# =============================================================================
# Gold tables are built for ONE purpose each. Completed revenue excludes
# cancelled and returned orders.

valid_sales = silver_orders.filter(
    ~F.col("order_status").isin("cancelled", "returned") & ~F.col("is_returned")
    & F.col("amount").isNotNull())

# Gold 1 — monthly revenue by category (for a trend chart)
gold_monthly = save(
    valid_sales.groupBy("order_month", "category")
               .agg(F.count("*").alias("orders"),
                    F.round(F.sum("amount"), 2).alias("revenue"))
               .orderBy("order_month", F.desc("revenue")),
    "gold", "monthly_category_revenue")
gold_monthly.show()

# Gold 2 — return rate by category (SQL this time — Lesson 05)
silver_orders.createOrReplaceTempView("silver_orders")
gold_returns = save(spark.sql("""
    SELECT category,
           COUNT(*)                                             AS orders,
           SUM(CASE WHEN is_returned THEN 1 ELSE 0 END)         AS returned,
           ROUND(100 * AVG(CASE WHEN is_returned THEN 1 ELSE 0 END), 1) AS return_rate_pct
    FROM silver_orders
    GROUP BY category
    ORDER BY return_rate_pct DESC
"""), "gold", "category_return_rate")
gold_returns.show()

# Gold 3 — customer value with tier, ranked within tier (joins + windows)
by_tier = Window.partitionBy("loyalty_tier").orderBy(F.desc("lifetime_value"))
gold_customers = save(
    valid_sales.groupBy("customer_id")
               .agg(F.count("*").alias("orders"),
                    F.round(F.sum("amount"), 2).alias("lifetime_value"),
                    F.max("order_date").alias("last_order"))
               .join(F.broadcast(silver_customers.select("customer_id", "city", "loyalty_tier")),
                     "customer_id", "left")
               .withColumn("rank_in_tier", F.dense_rank().over(by_tier)),
    "gold", "customer_value")

print("Top 2 customers in each loyalty tier:")
gold_customers.filter("rank_in_tier <= 2") \
              .orderBy("loyalty_tier", "rank_in_tier").show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# APPENDIX — the same pipeline as Lakeflow Declarative Pipelines (DLT)
# -----------------------------------------------------------------------------
# In Databricks you can declare each table and let the platform handle
# ordering, retries, incremental processing and data-quality expectations.
# This is NOT run here (it only works inside a Databricks pipeline). Compare
# it with the code above — the cleaning functions are reused unchanged:
#
#   import dlt
#
#   @dlt.table(comment="Raw orders, as received")
#   def bronze_orders():
#       return (spark.readStream.format("cloudFiles")
#               .option("cloudFiles.format", "csv").option("header", True)
#               .load("/Volumes/<catalog>/<schema>/course/retail/"))
#
#   @dlt.table(comment="Clean, de-duplicated orders")
#   @dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
#   @dlt.expect("date_parsed", "order_date IS NOT NULL")   # keep row, count it
#   @dlt.expect_or_fail("positive_amount", "amount IS NULL OR amount > 0")
#   def silver_orders():
#       return clean_orders(dlt.read("bronze_orders"))
#
#   @dlt.table(comment="Monthly revenue by category")
#   def gold_monthly_category_revenue():
#       return (dlt.read("silver_orders")
#               .groupBy("order_month", "category").agg(F.sum("amount").alias("revenue")))
#
# Your existing DATASET.zip has more DLT examples in the dlt/ folder.

# COMMAND ----------

# =============================================================================
# PROJECT EXERCISES — this is your portfolio piece; take your time
# =============================================================================
# P1. product_name still has "Headphone" vs "Headphones" and "T-shirt Xl".
#     Add a mapping in clean_orders so each product has ONE name, and add a
#     check that there are exactly N distinct products.
#
# P2. Add a gold table: revenue by payment_type and month.
#
# P3. Add a data-quality check that every silver customer has a
#     loyalty_tier other than "Unknown" — allow up to 15%. Does it pass?
#
# P4. Gold 3 uses dense_rank. Change it to find each city's single best
#     customer (row_number). How do you make ties deterministic?
#
# P5. Refactor: move clean_orders/clean_customers into lessons/pipeline.py,
#     import them here, and write a test file that builds a 3-row DataFrame
#     with createDataFrame and asserts clean_orders handles "$12.50",
#     "07-25-2025" and quantity "-1" correctly.
#
# P6. (Databricks) Run this notebook in Databricks writing Delta tables with
#     saveAsTable, then schedule it as a Job (Workflows -> Create job).

# COMMAND ----------

if not ON_DATABRICKS:
    spark.stop()
