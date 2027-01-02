import json
from datetime import timedelta
from delta.tables import DeltaTable
from loguru import logger

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType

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
        #  - Si es "dbconnect" (estamos desarrollando en nuestro ordenador con databricks-connect): importar la clase
        #    con "from databricks.connect import DatabricksSession" y usar DatabricksSession.builder.getOrCreate().
        #    El import debe hacerse aquí, DENTRO del if, y no al principio del fichero: el wheel se ejecutará en sitios
        #    donde no hace falta databricks-connect y puede no estar instalado.
        #  - Si es "local" (pyspark en nuestro ordenador, o el wheel instalado en la plataforma de Databricks):
        #    usar SparkSession.builder.getOrCreate()
        # En ambos casos, getOrCreate() devuelve la sesión existente, o crea una nueva si no existe ninguna.

        raise NotImplementedError("Ejercicio 1: completa el inicializador de FlujoDiario")   # borra esta línea

        self.config = None    # sustituye None por lo adecuado para leer el fichero de config como diccionario
        self.spark = None     # sustituye None por la sesión de Spark adecuada según self.config["EXECUTION_ENVIRONMENT"]

    def _crea_tabla_si_no_existe(self, schema: StructType):
        """
        Crea la tabla de salida, vacía, si todavía no existe. Si ya existe, no hace nada.
        :param schema: esquema que debe tener la tabla
        :return:
        """
        # Creamos la tabla self.config["output_table"] como tabla Delta manejada (gestionada), es decir, sin indicar
        # ninguna ruta. Debe utilizar liquid clustering por las columnas FlightDate y Origin (en ese orden), que son las
        # columnas por las que se suele filtrar. Para ello hay que usar el método clusterBy(...), antes de execute().
        # No se utiliza partitionBy: el clustering y el particionado no son compatibles en una misma tabla.
        raise NotImplementedError("Ejercicio 4: completa el método _crea_tabla_si_no_existe")   # borra esta línea

        # Añade a la siguiente sentencia la llamada a clusterBy(...)
        DeltaTable.createIfNotExists(self.spark)\
            .tableName(self.config["output_table"])\
            .addColumns(schema)\
            .execute()

    def procesa_diario(self, data_file: str):
        """
        Completa la documentación
        :param data_file:
        :return:
        """

        raise NotImplementedError("Ejercicio 4: completa el método procesa_diario")   # borra esta línea cuando resuelvas

        try:
            # Procesamiento diario: crea un nuevo objeto motor de ingesta con self.config, invoca a ingesta_fichero,
            # después a las funciones que añaden columnas adicionales, y finalmente incorpora los vuelos a la tabla
            # Delta indicada en self.config["output_table"] mediante una operación MERGE.

            motor_ingesta = None      # reemplaza None por un objeto MotorIngesta
            flights_df = None         # reemplaza None por la llamada adecuada

            # Paso 1. Invocamos al método para añadir la hora de salida UTC
            flights_with_utc = None   # reemplaza None por la llamada adecuada

            # Creamos la tabla si es la primera ingesta. Su esquema es el que devuelve aniade_intervalos_por_aeropuerto
            self._crea_tabla_si_no_existe(aniade_intervalos_por_aeropuerto(flights_with_utc).schema)

            # Paso 2. Para arreglar el intervalo faltante entre días, leemos de la tabla self.config["output_table"] los
            # vuelos del día previo. Si no hay datos de ese día, el resultado será un DF vacío, y no es un problema.
            dia_actual = flights_df.first().FlightDate
            dia_previo = dia_actual - timedelta(days=1)
            logger.info(f"Ingestando el día {dia_actual} y corrigiendo los últimos vuelos del día {dia_previo}")
            flights_previo = None     # reemplaza None por self.spark.read.table(...).where(F.col(...) == ...)

            # Unimos los vuelos del día previo con los del día actual (flights_with_utc). Los del día previo tienen 3
            # columnas más (FlightTime_next, Airline_next y diff_next) que vamos a volver a calcular, así que nos quedamos
            # solo con las columnas de flights_with_utc mediante select(...). Para unirlos por nombre de columna, y no
            # por posición, usamos unionByName
            df_unido = None           # reemplaza None por la unión de ambos DF

            # Paso 3. Invocamos al método para añadir información del vuelo siguiente
            df_with_next_flight = None    # reemplaza None por la llamada adecuada

            # Paso 4. Incorporamos df_with_next_flight a la tabla con una operación MERGE, llamando "t" a la tabla
            # destino (target) y "s" al DF origen (source).
            # (a) La condición del MERGE debe identificar cada vuelo. Un vuelo queda identificado por 4 columnas:
            #     FlightDate, Reporting_Airline, Flight_Number_Reporting_Airline y Origin. Todas deben coincidir en t y s.
            # (b) Si el vuelo ya existe en la tabla, hay que actualizar todas sus columnas, pero solo cuando haya cambiado
            #     alguna: usa whenMatchedUpdateAll(condition=hay_cambios). Así, del día previo solo se actualizan los
            #     últimos vuelos de cada aeropuerto, y no el día completo.
            # (c) Si el vuelo no existe en la tabla, hay que insertarlo.
            # (d) No olvides invocar a execute() al final.

            # hay_cambios es un string con una condición SQL que se cumple si alguna columna es distinta en t y en s.
            # El operador <=> es como la igualdad, pero funciona también con nulos: NULL <=> NULL es verdadero.
            hay_cambios = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in df_with_next_flight.columns)

            condicion_clave = None    # reemplaza None por un string con la condición SQL del apartado (a)

            # DeltaTable.forName(self.spark, ...).alias("t").merge(..., condicion_clave)...

        except Exception as e:
            logger.error(f"No se pudo escribir la tabla del fichero {data_file}")
            raise e


if __name__ == '__main__':
    # Con databricks-connect, el fichero de datos debe estar en un volumen: /Volumes/<catalogo>/<esquema>/<volumen>/...
    flujo = FlujoDiario("ruta/config/config.json")
    flujo.procesa_diario("/Volumes/<catalogo>/<esquema>/<volumen>/2023-01-01.json")

    # Recuerda que puedes crear el wheel ejecutando en la línea de comandos: uv build --wheel
