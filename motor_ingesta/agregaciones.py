from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession, DataFrame as DF, functions as F, Window


def aniade_hora_utc(spark: SparkSession, df: DF) -> DF:
    """
    Completa la documentación
    :param spark:
    :param df:
    :return:
    """

    # Antes de empezar el ejercicio 2, debemos unir a los vuelos la zona horaria del aeropuerto de salida del vuelo,
    # utilizando el CSV de timezones.csv y uniéndolo por código IATA (columna Origin de los datos con columna iata_code
    # del CSV), dejando a null los timezones de los aeropuertos que no aparezcan en dicho fichero CSV si los hubiera.
    # La lectura del CSV, que forma parte del paquete, ya está hecha: el DF timezones_df contiene su contenido.

    path_timezones = str(Path(__file__).parent) + "/resources/timezones.csv"
    timezones_pd = pd.read_csv(path_timezones)
    timezones_df = spark.createDataFrame(timezones_pd)

    raise NotImplementedError("Ejercicio 2: completa la función aniade_hora_utc")   # borra esta línea cuando resuelvas

    df_with_tz = None      # reemplaza None por df.join(...)

    # ----------------------------------------
    # FUNCIÓN PARA EL EJERCICIO 2 (2 puntos)
    # ----------------------------------------

    # Añadir por la derecha una columna llamada FlightTime de tipo timestamp, a partir de las columnas
    # FlightDate y DepTime. Para ello:
    # (a) añade una columna llamada castedHour (que borraremos más adelante) como resultado de convertir la columna
    # DepTime a string, y aplicarle a la columna de string la función F.lpad para obtener una nueva columna en la
    # que se ha añadido el carácter "0" por la izquierda tantas veces como sea necesario. De ese modo nos
    # aseguramos de que tendrá siempre 4 caracteres.
    #    OJO: algunos vuelos tienen DepTime = 2400, que significa que salieron justo a medianoche, es decir, a las 00:00
    #    del **día siguiente** a FlightDate. La hora "24:00" no es válida en un timestamp, así que hay que tratar este
    #    caso: en esos vuelos castedHour debe valer "0000", y la fecha que se use en el apartado (b) debe ser la del
    #    día siguiente. No deben quedar como nulos. Utiliza F.when(...).otherwise(...). La columna FlightDate original no debe cambiar.
    # (b) añade la columna FlightTime, de la forma "2023-12-25 20:04:00", concatenando lo siguiente (F.concat(...)):
    #    i. la columna resultante de convertir a string la fecha de salida. Esto nos dará la parte "2023-12-25". Esta
    #       columna será igual a la conversión a string de FlightDate, excepto en los vuelos que salieron a
    #       las 24:00, en cuyo caso habrá que convertir a string la fecha del **día siguiente** con F.date_add(...).
    #    ii. un objeto columna constante, igual a " " (carácter espacio)
    #    iii. la columna resultante de tomar el substring que empieza en la posición 1 y tiene longitud 2. Revisa
    #         la documentación del método substr de la clase Column, y aplica (F.col(...).substr(...))
    #     iv. un objeto columna constante igual a ":"
    #     v. la columna resultante de tomar el substring que empieza en la posición 3 y tiene longitud 2. Los puntos
    #        iii, iv y v nos darán la parte "20:04:00" como string
    #     vi. Por último, aplica la función cast("timestamp") al objeto columna devuelto por concat:
    #         F.concat(...).cast("timestamp"). Los pasos i a v deben hacerse **en una única transformación**
    # (c) Finalmente, en una nueva transformación, reemplaza la columna FlightTime por el resultado de aplicar la
    #     función F.to_utc_timestamp("columna", "time zone") siendo "columna" la columna FlightTime y siendo
    #     "iana_tz" la columna que contiene la zona horaria en base a la cuál debe interpretarse el timestamp
    #     que ya teníamos en FlightTime
    # (d) Antes de devolver el DF resultante, borra las columnas que estaban en timezones_df, así como la columna
    #     castedHour y cualquier otra columna auxiliar

    df_with_flight_time = None      # reemplaza None por la secuencia de transformaciones sobre df_with_tz

    return df_with_flight_time


def aniade_intervalos_por_aeropuerto(df: DF) -> DF:
    """
    Completa la documentación
    :param df:
    :return:
    """
    # ----------------------------------------
    # FUNCIÓN PARA EL EJERCICIO 3 (2 puntos)
    # ----------------------------------------

    # Queremos pegarle a cada vuelo la información del vuelo que despega justo después de su **mismo
    # aeropuerto de origen**. En concreto queremos saber la hora de despegue del siguiente vuelo y la compañía aérea.
    # Para ello, primero crea una columna de pares (FlightTime, Reporting_Airline), y después crea otra columna
    # adicional utilizando la función F.lag(..., -1) con dicha columna, dentro de una ventana que
    # debe estar particionada adecuadamente y ordenada adecuadamente. No debes utilizar la transformación sort()
    # de los DF, sino una ventana ordenada al crearla. Como hay vuelos que salen del mismo aeropuerto exactamente a
    # la misma hora, ordena la ventana por FlightTime, Reporting_Airline y Flight_Number_Reporting_Airline (en ese orden):
    # si solo usáramos FlightTime, el orden sería arbitrario (habría empates) y el resultado podría cambiar de una ejecución a otra.
    # Después, extrae los dos campos internos de la tupla como columnas llamadas "FlightTime_next" y "Airline_next",
    # y calcula una nueva columna diff_next con la diferencia en segundos entre la hora de salida de un vuelo y la
    # del siguiente, como la diferencia de ambas columnas (next menos actual) tras haberlas convertido al tipo "long".
    # El DF resultante de esta función debe ser idéntico al de entrada pero con 3 columnas nuevas añadidas por la
    # derecha, llamadas FlightTime_next, Airline_next y diff_next. Cualquier columna auxiliar debe borrarse.
    # Los vuelos cuyo FlightTime es nulo (por ejemplo los cancelados) no llegaron a despegar, así que no tienen vuelo
    # siguiente: en ellos las tres columnas nuevas deben quedar a nulo. Puedes conseguirlo con F.when(...), que devuelve
    # nulo cuando no se cumple la condición y no se ha indicado otherwise.

    raise NotImplementedError("Ejercicio 3: completa la función aniade_intervalos_por_aeropuerto")   # borra esta línea

    w = None                        # reemplaza None por la ventana
    df_with_next_flight = None      # reemplaza None por la secuencia de transformaciones

    return df_with_next_flight
