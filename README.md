# Tarea final del curso de Spark: un motor de ingesta

El objetivo es generar un paquete de Python (un fichero *wheel*), instalarlo y probar su funcionamiento en
[este notebook](notebooks/actividad_spark.ipynb), donde están las instrucciones de cada ejercicio.

## 1. Qué necesitas instalar

Hay dos formas de trabajar. Cada una corresponde a un **grupo de dependencias** del fichero `pyproject.toml`:

| | Grupo `desarrollo` | Grupo `testing` |
|---|---|---|
| Para qué sirve | **Desarrollar la actividad** | Ejecutar los tests unitarios en tu ordenador |
| Librería que instala | `databricks-connect` | `pyspark` 4.2.0 |
| Dónde se ejecuta Spark | En la plataforma de Databricks | En tu ordenador |
| ¿Instalar Java (JDK 17) y configurar `JAVA_HOME`? | **No** | Sí |
| ¿`winutils` y `HADOOP_HOME` en Windows? | **No** | Sí |
| ¿Cuenta de Databricks? | Sí (sirve la Free Edition) | No |

**Para hacer la actividad basta con el grupo `desarrollo`.** Con él **NO hace falta instalar `pyspark`, NI Java, NI
configurar `JAVA_HOME` o `HADOOP_HOME`, NI descargar `winutils`**: tu ordenador solo envía las operaciones a Databricks.

El grupo `testing` solo hace falta si quieres ejecutar los tests unitarios de la forma recomendada (ver
[apartado 4](#4-tests-unitarios-opcional)).

## 2. Crear el entorno virtual

1. Clona este repositorio y abre una terminal en la carpeta del proyecto, donde está el fichero `pyproject.toml`.
2. Instala [uv](https://docs.astral.sh/uv/getting-started/installation/), si no lo tienes:
   * Windows (PowerShell): `powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"`
   * macOS y Linux: `curl -LsSf https://astral.sh/uv/install.sh | sh`
3. Crea el entorno. Este comando crea la carpeta `.venv` e instala todo lo necesario. Si no tienes Python 3.12, uv lo
   descarga:

   ```
   uv sync --group desarrollo
   ```

4. Selecciona ese entorno en tu IDE:
   * **PyCharm**: Settings -> Project -> Python Interpreter -> Add Interpreter -> Add Local Interpreter -> Select
     existing, y elige `.venv\Scripts\python.exe` (en macOS y Linux, `.venv/bin/python`).
   * **VS Code**: abre la paleta de comandos, elige *Python: Select Interpreter* y después el de la carpeta `.venv`.

Para abrir el notebook en tu ordenador puedes usar el propio IDE o JupyterLab, que ya queda instalado:
`uv run --group desarrollo jupyter lab`

**Cambiar de un grupo a otro**: `databricks-connect` y `pyspark` no pueden estar instalados a la vez. Solo hay un entorno,
`.venv`, y se cambia de modo repitiendo el comando con el otro grupo (`uv sync --group testing` o
`uv sync --group desarrollo`). uv desinstala uno e instala el otro. Cierra antes los notebooks que tengas abiertos.

## 3. Desarrollar con databricks-connect

### Conexión con Databricks

Instala la [CLI de Databricks](https://docs.databricks.com/aws/en/dev-tools/cli/install) e inicia sesión con
`databricks auth login --host <URL de tu workspace>`. Se creará un perfil en el fichero `.databrickscfg` de tu carpeta de
usuario. Edítalo para indicar dónde se ejecutará Spark, añadiendo a tu perfil **una** de estas dos líneas:

```
serverless_compute_id = auto
cluster_id = <id de tu cluster>
```

La primera es para cómputo serverless (la única opción en la Free Edition) y la segunda para un cluster. Si tu perfil no se
llama `DEFAULT`, indica su nombre en la variable de entorno `DATABRICKS_CONFIG_PROFILE`.

### La propiedad `EXECUTION_ENVIRONMENT` de config.json

Indica qué tipo de sesión de Spark debe crear la clase `FlujoDiario`:

| Dónde ejecutas el código | Valor | Sesión |
|---|---|---|
| En tu ordenador, con el grupo `desarrollo` | `"databricks"` | `DatabricksSession` |
| En tu ordenador, con el grupo `testing` | `"local"` | `SparkSession` |
| **En la plataforma de Databricks**, con el wheel instalado | `"local"` | `SparkSession` |

En la plataforma de Databricks la sesión ya está creada y no se utiliza `databricks-connect`. Por eso el wheel no lo
incluye entre sus dependencias, y por eso debes cambiar el valor a `"local"` antes de subir allí el `config.json`.

### Ficheros de datos y tabla de salida

Usamos siempre **volúmenes** de Unity Catalog para los ficheros y **tablas manejadas** para el resultado.

* Los ficheros de datos `2023-01-01.json` y `2023-01-02.json` forman parte de `flights_json.zip`, que está en la sección
  principal del curso. Súbelos a un volumen: en *Catalog*, elige un catálogo y un esquema, crea un volumen con *Create ->
  Volume* y pulsa *Upload to this volume*. En la Free Edition puedes usar el catálogo `workspace` y el esquema `default`.
* Su ruta, que debes indicar en las variables `path_json_primer_dia` y `path_json_segundo_dia` del notebook, será
  `/Volumes/<catalogo>/<esquema>/<volumen>/2023-01-01.json`.
* Con el grupo `desarrollo` los datos se leen **desde Databricks**, así que deben estar en el volumen. En cambio,
  `config.json` lo lee Python en tu ordenador, así que su ruta es la de tu disco.
* La tabla de salida es la propiedad `output_table` de `config.json`. Puedes usar `esquema.tabla` o
  `catalogo.esquema.tabla`. Debe ser una tabla manejada, así que **no uses `option("path", "...")` al escribir**.

## 4. Tests unitarios (opcional)

**Forma recomendada: grupo `testing`.** Un test unitario no debería depender de ningún sistema externo, así que lo adecuado
es ejecutarlos con `pyspark` en tu ordenador. Esto **sí requiere** instalar antes:

* El JDK 17, con la variable de entorno `JAVA_HOME` apuntando a su carpeta.
* Solo en Windows: `winutils.exe` y `hadoop.dll`, con la variable de entorno `HADOOP_HOME`, tal como se explica en el
  mensaje de bienvenida del foro.

```
uv sync --group testing
uv run --group testing pytest
```

Después, vuelve a `uv sync --group desarrollo` para seguir desarrollando.

**Alternativa sencilla: grupo `desarrollo`.** Si no quieres instalar Java, puedes ejecutar los tests con
`databricks-connect`: `uv run --group desarrollo pytest`. **No es lo recomendado**: necesitan conexión, son más lentos y
consumen recursos de tu plataforma. Además, `test_ingesta_fichero` se omite, porque Databricks no puede leer un fichero que
está en tu ordenador.

Con el grupo `testing` también puedes ejecutar el notebook completo en tu ordenador, usando `"local"` como
`EXECUTION_ENVIRONMENT`, rutas de tu disco y un nombre de tabla sin catálogo (`esquema.tabla`). Los datos se guardan en la
carpeta `spark-warehouse`.

## 5. Generar el wheel y probarlo en Databricks

```
uv build --wheel
```

El wheel se crea en la carpeta `dist`. Solo declara como dependencias `loguru` y `pandas`: los grupos de `pyproject.toml`
sirven para crear tu entorno y nunca forman parte del paquete.

Para probarlo en la plataforma de Databricks, sube al volumen el wheel y el `config.json` (con `EXECUTION_ENVIRONMENT` a
`"local"`), importa el notebook en tu Workspace y utiliza en él las rutas `/Volumes/...`.

## 6. Entrega

Son dos ficheros, o tres si haces el ejercicio opcional. Deben entregarse separados, **sin comprimir**:

* El fichero wheel creado a partir del proyecto.
* El notebook relleno, con el nombre `actividad_spark.ipynb` (¡sin cambiarle el nombre!).
* Opcional: `test_ingesta.py` relleno. Los tests no pertenecen al paquete, por eso se entregan aparte.
