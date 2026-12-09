import io
import os
import boto3
import requests
from botocore.client import Config
from botocore.exceptions import ClientError


def github_csv_to_s3(
    github_raw_url: str,
    bucket_name: str,
    s3_object_key: str,
    endpoint_url: str,
    aws_access_key_id: str,
    aws_secret_access_key: str,
    github_token: str | None = None,
):
    """
    GitHub'dan CSV dosyasını çeker ve diske kaydetmeden doğrudan RustFS (S3) üzerine yükler.
    """
    headers = {}
    if github_token:
        headers["Authorization"] = f"token {github_token}"

    try:
        # 1. GitHub'dan dosyayı indir (requests /raw/ linkindeki yönlendirmeyi otomatik takip eder)
        print(f"İndiriliyor: {github_raw_url}")
        response = requests.get(github_raw_url, headers=headers, timeout=30)
        response.raise_for_status()

        # 2. İçeriği bellek içi binary stream'e (BytesIO) dönüştür
        csv_buffer = io.BytesIO(response.content)

        # 3. RustFS (S3 uyumlu) istemcisini oluştur
        s3_client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
            region_name="us-east-1",  # Boto3 doğrulaması için dummy region
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        )

        # Bucket yoksa otomatik oluştur (opsiyonel güvenlik önlemi)
        try:
            s3_client.head_bucket(Bucket=bucket_name)
        except ClientError:
            print(f"'{bucket_name}' bucket'ı bulunamadı, oluşturuluyor...")
            s3_client.create_bucket(Bucket=bucket_name)

        # 4. Dosyayı yükle
        print(f"RustFS'e yükleniyor -> {endpoint_url}/{bucket_name}/{s3_object_key}")
        s3_client.upload_fileobj(
            Fileobj=csv_buffer,
            Bucket=bucket_name,
            Key=s3_object_key,
            ExtraArgs={"ContentType": "text/csv"},
        )

        print("Aktarım başarıyla tamamlandı.")

    except requests.exceptions.RequestException as e:
        print(f"GitHub indirme hatası: {e}")
    except ClientError as e:
        print(f"RustFS S3 yükleme hatası: {e}")


if __name__ == "__main__":
    # GitHub ve Hedef Bilgileri
    GITHUB_CSV_URL = "https://github.com/erkansirin78/datasets/raw/master/Churn_Modelling.csv"
    S3_BUCKET = "airflow-demo"
    S3_KEY = "dataops/ml/Churn_Modelling.csv"
    GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")  # Public repo ise None döner

    # RustFS Bağlantı ve Kimlik Bilgileri (Ortam değişkeninden okur, yoksa varsayılanı kullanır)
    RUSTFS_ENDPOINT = os.getenv("RUSTFS_ENDPOINT", "http://rustfs:9000")
    RUSTFS_ACCESS_KEY = os.getenv("RUSTFS_ACCESS_KEY", "dataops")
    RUSTFS_SECRET_KEY = os.getenv("RUSTFS_SECRET_KEY", "Ankara06")

    github_csv_to_s3(
        github_raw_url=GITHUB_CSV_URL,
        bucket_name=S3_BUCKET,
        s3_object_key=S3_KEY,
        endpoint_url=RUSTFS_ENDPOINT,
        aws_access_key_id=RUSTFS_ACCESS_KEY,
        aws_secret_access_key=RUSTFS_SECRET_KEY,
        github_token=GITHUB_TOKEN,
    )