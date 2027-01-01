import json
from datetime import timedelta
from loguru import logger

from pyspark.sql import SparkSession, functions as F

from motor_ingesta.agregaciones import aniade_hora_utc, aniade_intervalos_por_aeropuerto
from motor_ingesta.motor_ingesta import MotorIngesta


class FlujoDiario:

    def __init__(self, config_file: str):
        """
        Completa la documentación
        :param config_file:
        """
        # Leer como diccionario el fichero json indicado en la ruta config_file, usando json.load(f) del paquete json
        # y almacenarlo en self.config.
        # Después, guardar en self.spark la sesión de Spark, según el valor de self.config["EXECUTION_ENVIRONMENT"]:
        #  - Si es "databricks" (estamos desarrollando en nuestro ordenador con databricks-connect): importar la clase
        #    con "from databricks.connect import DatabricksSession" y usar DatabricksSession.builder.getOrCreate().
        #    El import debe hacerse aquí, DENTRO del if, y no al principio del fichero: el wheel se ejecutará en sitios
        #    donde no hace falta databricks-connect y puede no estar instalado.
        #  - Si es "local" (pyspark en nuestro ordenador, o el wheel instalado en la plataforma de Databricks):
        #    usar SparkSession.builder.getOrCreate()
        # En ambos casos, getOrCreate() devuelve la sesión existente, o crea una nueva si no existe ninguna.

        raise NotImplementedError("Ejercicio 1: completa el inicializador de FlujoDiario")   # borra esta línea

        self.config = None    # sustituye None por lo adecuado para leer el fichero de config como diccionario
        self.spark = None     # sustituye None por la sesión de Spark adecuada según self.config["EXECUTION_ENVIRONMENT"]

    def procesa_diario(self, data_file: str):
        """
        Completa la documentación
        :param data_file:
        :return:
        """

        raise NotImplementedError("Ejercicio 4: completa el método procesa_diario")   # borra esta línea cuando resuelvas

        try:
            # Procesamiento diario: crea un nuevo objeto motor de ingesta con self.config, invoca a ingesta_fichero,
            # después a las funciones que añaden columnas adicionales, y finalmente guarda el DF en la tabla indicada en
            # self.config["output_table"], que debe crearse como tabla manejada (gestionada), es decir, sin indicar
            # ninguna ruta, siempre particionando por FlightDate. Tendrás que usar .write(...).saveAsTable(...)
            # Conviene utilizar el número de particiones indicado en self.config["output_partitions"]

            motor_ingesta = None      # reemplaza None por un objeto MotorIngesta
            flights_df = None         # reemplaza None por la llamada adecuada

            # Paso 1. Invocamos al método para añadir la hora de salida UTC
            flights_with_utc = None   # reemplaza None por la llamada adecuada

            # -----------------------------
            #  CÓDIGO PARA EL EJERCICIO 4
            # -----------------------------
            # Paso 2. Para resolver el ejercicio 4 que arregla el intervalo faltante entre días,
            # hay que leer de la tabla self.config["output_table"] la partición del día previo si existiera. Podemos
            # obviar este código hasta llegar al ejercicio 4 del notebook
            dia_actual = flights_df.first().FlightDate
            dia_previo = dia_actual - timedelta(days=1)

            if self.spark.catalog.tableExists(self.config["output_table"]):
                # Leer la tabla self.config["output_table"] quedándonos solo con los vuelos de dia_previo. Si la tabla
                # existe pero no tiene datos de ese día, el resultado será un DF vacío, lo cual no es un problema.
                logger.info(f"Leyendo de la tabla la partición del día {dia_previo}")
                flights_previo = None     # reemplaza None por self.spark.read.table(...).where(F.col(...) == ...)

                # Añadir a flights_with_utc las 3 columnas que le faltan con F.lit(None), haciendo cast al tipo adecuado
                # de cada una ("timestamp", "string" y "bigint"), y unirlo con flights_previo.
                # OJO: hacer select(flights_previo.columns) para tenerlas en el mismo orden antes de
                # la unión, ya que la columna de partición se había ido al final al escribir
                df_unido = None           # reemplaza None por la secuencia de transformaciones

                # No debemos sobrescribir la misma tabla de la que estamos leyendo. Por eso guardamos antes el
                # resultado de la unión en una tabla provisional, y continuamos a partir de ella
                df_unido.write.mode("overwrite").saveAsTable("tabla_provisional")
                df_unido = self.spark.read.table("tabla_provisional")

            else:
                logger.info(f"La tabla {self.config['output_table']} todavía no existe: no hay datos del día previo")
                df_unido = flights_with_utc           # lo dejamos como está

            # Paso 3. Invocamos al método para añadir información del vuelo siguiente
            df_with_next_flight = None    # reemplaza None por la llamada adecuada

            # Paso 4. Escribimos el DF en la tabla manejada self.config["output_table"], sin indicar ninguna ruta, con
            # el número de particiones indicado en self.config["output_partitions"]
            # df_with_next_flight.coalesce(...).write.mode("overwrite").option("partitionOverwriteMode", "dynamic")...

            # Borrar la tabla provisional si la hubiéramos creado
            self.spark.sql("DROP TABLE IF EXISTS tabla_provisional")

        except Exception as e:
            logger.error(f"No se pudo escribir la tabla del fichero {data_file}")
            raise e


if __name__ == '__main__':
    # Con databricks-connect, el fichero de datos debe estar en un volumen: /Volumes/<catalogo>/<esquema>/<volumen>/...
    flujo = FlujoDiario("ruta/config/config.json")
    flujo.procesa_diario("/Volumes/<catalogo>/<esquema>/<volumen>/2023-01-01.json")

    # Recuerda que puedes crear el wheel ejecutando en la línea de comandos: uv build --wheel
