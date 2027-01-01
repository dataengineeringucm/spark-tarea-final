import json
from collections import namedtuple
from pathlib import Path

import pytest
from motor_ingesta.motor_ingesta import MotorIngesta
from motor_ingesta.agregaciones import aniade_intervalos_por_aeropuerto, aniade_hora_utc
from pyspark.sql import functions as F


def test_aplana(spark):
    """
    Testea que el aplanado se haga correctamente con un DF creado ad-hoc
    :param spark: SparkSession configurada localmente
    :return:
    """
    # La variable spark es un fixture - un objeto que se crea automáticamente al arrancar todos los tests
    # (consulta conftest.py)

    # Definimos dos clases de tuplas asignando nombres a cada campo de la tupla.
    # Las usaremos después para crear objetos
    tupla3 = namedtuple("tupla3", ["a1", "a2", "a3"])
    tupla2 = namedtuple("tupla2", ["b1", "b2"])

    test_df = spark.createDataFrame(
        [(tupla3("a", "b", "c"), "hola", 3, [tupla2("pepe", "juan"), tupla2("pepito", "juanito")])],
        ["tupla", "nombre", "edad", "amigos"]
        # La columna tupla es un struct de 3 campos. La columna amigos es un array de structs, de 2 campos cada uno
    )

    # Invocamos al método aplana_df de la clase MotorIngesta para aplanar el DF test_df
    raise NotImplementedError("Ejercicio opcional: completa test_aplana")   # borra esta línea cuando resuelvas

    aplanado_df = None

    # Comprobamos (assert) que cada una de las columnas a1, a2, a3, b1, b2, nombre, edad
    # están incluidas en la lista de columns de aplanado_df. Las columnas "tupla" y "amigos" ya no deben existir

    # assert(...)


def test_ingesta_fichero(spark):
    """
    Comprueba que la ingesta de un fichero JSON de prueba se hace correctamente. Utiliza el fichero
    JSON existente en la carpeta tests/resources
    :param spark: SparkSession inicializada localmente
    :return:
    """
    ##################################################
    #            EJERCICIO OPCIONAL
    ##################################################

    if type(spark).__module__.startswith("pyspark.sql.connect"):
        pytest.skip("Con databricks-connect, Spark no puede leer un fichero que está en tu ordenador. Usa el grupo testing")

    carpeta_este_fichero = str(Path(__file__).parent)
    path_test_config = carpeta_este_fichero + "/resources/test_config.json"
    path_test_data = carpeta_este_fichero + "/resources/test_data.json"

    # Leer el fichero test_config.json como diccionario con json.load(f)
    # with ... :
    #    config = json.load(f)
    raise NotImplementedError("Ejercicio opcional: completa test_ingesta_fichero")   # borra esta línea cuando resuelvas

    config = None

    # Crear un objeto motor de ingesta a partir del diccionario config
    motor_ingesta = MotorIngesta(config)

    # Ingestar el fichero JSON de datos que hay en path_test_data mediante la variable motor_ingesta
    datos_df = motor_ingesta.ingesta_fichero(path_test_data)

    # Comprobar que los datos ingestados tienen una sola fila y las columnas nombre, parentesco, numero, profesion
    # assert(...)  # comprobar que tiene 4 columnas y que nombre, parentesco, numero, profesion están incluidas

    # Extraer el objeto de la primera fila
    primera_fila = datos_df.first()
    # assert(...)  # comprobar que la primera fila contiene los valores adecuados en cada uno de sus 4 campos



def test_aniade_intervalos_por_aeropuerto(spark):
    """
    Comprueba que las variables añadidas con información del vuelo inmediatamente posterior que sale del mismo
    aeropuerto están bien calculadas
    :param spark: SparkSession inicializada localmente
    :return:
    """

    ##################################################
    #            EJERCICIO OPCIONAL
    ##################################################

    test_df = spark.createDataFrame(
        [("JFK", "2023-12-25 15:35:00", "American_Airlines", 100),
         ("JFK", "2023-12-25 17:35:00", "Iberia", 200),
         ("JFK", None, "Iberia", 300)],         # vuelo cancelado: no tiene hora de salida
        ["Origin", "FlightTime", "Reporting_Airline", "Flight_Number_Reporting_Airline"]
    ).withColumn("FlightTime", F.col("FlightTime").cast("timestamp"))

    raise NotImplementedError("Ejercicio opcional: completa test_aniade_intervalos_por_aeropuerto")   # borra esta línea

    # Completa el DataFrame que deberíamos obtener: las columnas de test_df más FlightTime_next, Airline_next y diff_next.
    # Recuerda convertir FlightTime y FlightTime_next a timestamp
    expected_df = None

    result_df = aniade_intervalos_por_aeropuerto(test_df)
    assert(result_df.columns == expected_df.columns)

    # Recogemos las filas de ambos DF en el mismo orden para poder compararlas
    expected_rows = None     # reemplaza None por las filas de expected_df: sort(...).collect()
    actual_rows = None       # reemplaza None por las filas de result_df: sort(...).collect()

    # Comparar los objetos Row de ambas listas
    # assert(...)


def test_aniade_hora_utc(spark):
    """
    Comprueba que la columna FlightTime en la zona horaria UTC está correctamente calculada
    :param spark: SparkSession inicializada localmente
    :return:
    """
    ##################################################
    #            EJERCICIO OPCIONAL
    ##################################################

    test_df = spark.createDataFrame(
        [("JFK", "2023-12-25", 1535),
         ("JFK", "2023-12-25", 2400),           # sale a medianoche: son las 00:00 del día siguiente
         ("JFK", "2023-12-25", None)],          # vuelo cancelado: no tiene hora de salida
        ["Origin", "FlightDate", "DepTime"]
    )

    raise NotImplementedError("Ejercicio opcional: completa test_aniade_hora_utc")   # borra esta línea cuando resuelvas

    # Completa el DataFrame que deberíamos obtener: las columnas de test_df más FlightTime, de tipo timestamp.
    # En diciembre, Nueva York tiene 5 horas menos que UTC
    expected_df = None

    result_df = aniade_hora_utc(spark, test_df)
    assert(result_df.columns == expected_df.columns)

    # Recogemos las filas de ambos DF en el mismo orden para poder compararlas
    expected_rows = None     # reemplaza None por las filas de expected_df: sort(...).collect()
    actual_rows = None       # reemplaza None por las filas de result_df: sort(...).collect()

    # Comparar los objetos Row de ambas listas
    # assert(...)
