import os
import io
import boto3
from dotenv import load_dotenv
from botocore.exceptions import NoCredentialsError
# Importamos las configuraciones que acabamos de escribir en el otro archivo
from config import BUCKET_S3, AWS_REGION

def enviar_a_s3(dataframe, nombre_archivo):
    """
    Carga variables de entorno, se conecta a AWS S3 de forma segura
    y sube un DataFrame de Pandas convertido a formato CSV.
    """
    print(f"Subiendo archivo {nombre_archivo} a S3...")

    # Cargamos el archivo secreto .env
    load_dotenv()

    # Extraemos las llaves desde el sistema operativo
    aws_key = os.getenv('AWS_ACCESS_KEY_ID')
    aws_secret = os.getenv('AWS_SECRET_ACCESS_KEY')

    # Creamos el cliente usando las constantes de config.py
    s3_client = boto3.client(
        's3',
        aws_access_key_id=aws_key,
        aws_secret_access_key=aws_secret,
        region_name=AWS_REGION
    )

    # Convertimos el DataFrame a texto en memoria (CSV)
    csv_buffer = io.StringIO()
    dataframe.to_csv(csv_buffer, index=False, encoding='utf-8')

    # Intentamos la carga en el bucket
    try:
        s3_client.put_object(
            Bucket=BUCKET_S3,  # Usamos la constante importada
            Key=nombre_archivo,                     
            Body=csv_buffer.getvalue()              
        )
        print(f"¡Éxito! Archivo guardado en el Data Lake.")
    except NoCredentialsError:
        print("Error: Credenciales de AWS no válidas.")
    except Exception as e:
        print(f"Error inesperado al subir a S3: {e}")