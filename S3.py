import logging
import pandas as pd
import requests
from datetime import datetime

#importamos las constantes de configuración config.py y la funcion desde aws_utils.py
from config import API_KEY, CIUDADES
from aws_utils import enviar_a_s3

# =========================================================
# CONFIGURACIÓN DE LOGS (Añadir este bloque)
# =========================================================
logging.basicConfig(
    level=logging.INFO, # Indica que registre mensajes informativos, advertencias y errores
    format='%(asctime)s [%(levelname)s] %(message)s',#El formato: Fecha/Hora [Tipo de Log] Mensaje
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.FileHandler("pipeline_ingesta.log", encoding='utf-8'),# Crea y escribe en este archivo local
        logging.StreamHandler() # Muestra lo mismo en la terminal
    ]
)
# =========================================================
#Pipeline principal de ingesta
# =========================================================

def ejecutar_pipeline():
    logging.info("Iniciando  pipeline deingesta climatica..")

    lista_registros = []

    #recorremos la lista de ciudades importada desde config.py
    for ciudad in CIUDADES:
        logging.info(f"Consultando datos para {ciudad}...")

        #contruimos la URL usando la API_KEY de config.py
        url_api=  f"https://weather.visualcrossing.com/VisualCrossingWebServices/rest/services/timeline/{ciudad}/today?unitGroup=metric&include=current&key={API_KEY}&contentType=json"

        try:
            response = requests.get(url_api)
            response.raise_for_status()
            data = response.json()

            current_conditions = data['currentConditions']

            #creamos nuestro diccionario estructurado
            registro = {
                "ciudad": data['address'],
                "latitud": data ['latitude'],
                "longitud": data['longitude'],
                "fecha_hora_api": current_conditions['datetime'],
                "temperatura": current_conditions['temp'],
                "humedad": current_conditions['humidity'],
                "precipitacion": current_conditions['precip'],
                "viento": current_conditions['windspeed'],
                "condiciones": current_conditions['conditions'],
                "fecha_ingesta": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            }

            lista_registros.append(registro)
            logging.info(f"Datos obtenidos para {ciudad}") # Log de éxito por cada ciudad

        except requests.exceptions.RequestException as e:
            logging.error(f"Error de red o API al consultar {ciudad}: {e}")
            continue

        #si logramos recolectar datos, creamos el Dataframe y lo mandamos a S3
        if lista_registros:
            logging.info(f"Enviando {len(lista_registros)}registros en el dataframe de pandas..")
            df= pd.DataFrame(lista_registros)

            ahora=datetime.now()
            ruta_s3=f"raw/clima/anio={ahora.year}/mes={ahora.month:02d}/dia={ahora.day:02d}/datos_clima_{ahora.strftime('%H%M%S')}.csv"

            try:
                logging.info(f"enciando el dataframe a S3 en la ruta: {ruta_s3}...")
                enviar_a_s3(df, ruta_s3)
                logging.info("Archivo enviado exitosamente a S3.")
            except Exception as e:
                logging.error(f"Error al enviar el archivo a S3: {e}")

            #ejecutamos la funcion que importamos desde aws_utils.py
            enviar_a_s3(df, ruta_s3)
        else:
            logging.warning("No se recolectaron datos para ninguna ciudad. No se enviará nada a S3.")

# DISPARADOR DEL SCRIPT
if __name__=="__main__":
 ejecutar_pipeline()