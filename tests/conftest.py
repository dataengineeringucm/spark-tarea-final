import os
import sys

import pytest


@pytest.fixture(scope="session", autouse=True)
def spark():
    """
    Sesión de Spark que usan todos los tests.
     - Grupo "testing" (recomendado): Spark local con pyspark, sin conectarse a ningún sistema externo.
     - Grupo "desarrollo": como no está instalado pyspark sino databricks-connect, los tests se ejecutan en Databricks.
    """
    try:
        from databricks.connect import DatabricksSession
    except ImportError:
        from pyspark.sql import SparkSession
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        return SparkSession.builder.master("local[2]").getOrCreate()

    return DatabricksSession.builder.getOrCreate()
