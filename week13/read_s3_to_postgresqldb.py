import io
import os
import boto3
import pandas as pd
from botocore.client import Config
from botocore.exceptions import ClientError
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError


def rustfs_csv_to_postgres(
    bucket_name: str,
    s3_object_key: str,
    endpoint_url: str,
    aws_access_key_id: str,
    aws_secret_access_key: str,
    pg_conn_str: str,
    target_table: str,
    target_schema: str = "public",
    if_exists: str = "replace",
):
    """
    RustFS üzerindeki CSV dosyasını bellek üzerinden okur ve PostgreSQL'e tablo olarak yazar.
    """
    try:
        # 1. RustFS (S3 uyumlu) istemcisini oluştur ve dosyayı çek
        s3_client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
            region_name="us-east-1",
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        )

        print(f"RustFS'ten okunuyor -> {endpoint_url}/{bucket_name}/{s3_object_key}")
        response = s3_client.get_object(Bucket=bucket_name, Key=s3_object_key)
        csv_bytes = response["Body"].read()

        # 2. CSV verisini Pandas DataFrame'e yükle
        df = pd.read_csv(io.BytesIO(csv_bytes))
        # PostgreSQL standartlarına uyum için sütun isimlerini küçük harfe çevir (opsiyonel ama önerilir)
        df.columns = [col.strip().lower() for col in df.columns]
        print(f"Veri okundu: {len(df)} satır, {len(df.columns)} sütun.")

        # 3. PostgreSQL bağlantısını oluştur ve tabloya yaz
        engine = create_engine(pg_conn_str)

        with engine.begin() as conn:
            # Hedef şema yoksa oluştur
            conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {target_schema};"))

        print(f"PostgreSQL'e yazılıyor -> {target_schema}.{target_table} (mod: {if_exists})")
        df.to_sql(
            name=target_table,
            con=engine,
            schema=target_schema,
            if_exists=if_exists,  # 'replace', 'append' veya 'fail'
            index=False,
            method="multi",       # Çoklu satır INSERT ile yazma hızını artırır
            chunksize=1000,
        )

        print("PostgreSQL tablo aktarımı başarıyla tamamlandı.")

    except ClientError as e:
        print(f"RustFS okuma hatası: {e}")
    except SQLAlchemyError as e:
        print(f"PostgreSQL yazma hatası: {e}")
    except Exception as e:
        print(f"Beklenmeyen hata: {e}")


if __name__ == "__main__":
    # RustFS Kaynak Bilgileri
    RUSTFS_ENDPOINT = os.getenv("RUSTFS_ENDPOINT", "http://rustfs:9000")
    RUSTFS_ACCESS_KEY = os.getenv("RUSTFS_ACCESS_KEY", "dataops")
    RUSTFS_SECRET_KEY = os.getenv("RUSTFS_SECRET_KEY", "Ankara06")
    S3_BUCKET = "airflow-demo"
    S3_KEY = "dataops/ml/Churn_Modelling.csv"

    # PostgreSQL Hedef Bilgileri
    PG_HOST = os.getenv("PG_HOST", "postgres")
    PG_PORT = os.getenv("PG_PORT", "5432")
    PG_DB = os.getenv("PG_DB", "traindb")
    PG_USER = os.getenv("PG_USER", "train")
    PG_PASSWORD = os.getenv("PG_PASSWORD", "Ankara06")

    PG_CONN_STR = f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    TARGET_SCHEMA = "public"
    TARGET_TABLE = "churn_modelling"

    rustfs_csv_to_postgres(
        bucket_name=S3_BUCKET,
        s3_object_key=S3_KEY,
        endpoint_url=RUSTFS_ENDPOINT,
        aws_access_key_id=RUSTFS_ACCESS_KEY,
        aws_secret_access_key=RUSTFS_SECRET_KEY,
        pg_conn_str=PG_CONN_STR,
        target_table=TARGET_TABLE,
        target_schema=TARGET_SCHEMA,
        if_exists="replace",
    )