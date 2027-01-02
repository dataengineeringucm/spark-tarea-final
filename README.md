# Tarea final del curso de Spark: un motor de ingesta sencillo

El objetivo es crear un paquete de Python (un fichero *wheel*), instalarlo y probar su funcionamiento en
[este notebook](notebooks/actividad_spark.ipynb), donde están las instrucciones de cada ejercicio. Gestionaremos
las dependencias mediante [uv](https://docs.astral.sh/uv/getting-started/installation/), 
que se encarga de crear un entorno virtual y de instalar las dependencias necesarias para cada grupo de desarrollo o testing.

## 1. Instalación

Hay dos formas de trabajar. Cada una corresponde a un **grupo de dependencias** del fichero `pyproject.toml`:

| | Grupo `desarrollo` | Grupo `testing` |
|---|---|---|
| Finalidad | **Desarrollar la actividad** | Ejecutar los tests unitarios en tu ordenador |
| Librería que instala | `databricks-connect`>=19.0 | `pyspark`== 4.2.0 y `delta-spark`== 4.5.0 |
| Dónde se ejecuta Spark | En la plataforma de Databricks | En tu ordenador |
| Necesita Java (JDK 17) y configurar `JAVA_HOME` | **No** | Sí |
| Necesita `winutils` y `HADOOP_HOME` en Windows  | **No** | Sí |
| Necesita cuenta de Databricks | Sí (sirve Free Edition) | No |

**Para hacer la actividad basta con el grupo `desarrollo`.** Con él no hace falta instalar `pyspark`, Java,
ni nada similar: tu ordenador solo envía las operaciones a Databricks.

El grupo `testing` solo hace falta si quieres ejecutar los tests unitarios de la forma recomendada (ver
[apartado 4](#4-tests-unitarios-opcional)). Frecuentemente, las máquinas donde se ejecutan de manera automatizada
los tests unitarios (habitualmente en un ciclo de integración continua) no tienen acceso a Databricks (y no lo necesitan,
puesto que los datos de juguete para tests unitarios se generan en el propio test o se incluyen en el repositorio),
así que lo habitual es ejecutar los tests unitarios instalando `pyspark` en la propia máquina que los ejecutará.
En entornos empresariales, los tests unitarios de cualquier repositorio en cualquier lenguaje suelen crear un
contenedor al vuelo donde se instalan las dependencias necesarias de ese software en particular, y el contenedor 
queda destruido posteriormente y no ensucia el entorno para otros proyectos.

## 2. Crear el entorno virtual

1. Clona este repositorio y abre una terminal en la carpeta del proyecto, donde está el fichero `pyproject.toml`. 
Asegúrate de clonarlo desde tu IDE (Pycharm o VS Code) para que reconozca el proyecto como un proyecto de Python y pueda seleccionar 
el intérprete del entorno virtual que vamos a crear.
2. Instala [uv](https://docs.astral.sh/uv/getting-started/installation/), si no lo tienes:
   * Windows (PowerShell): `powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"`
   * macOS y Linux: `curl -LsSf https://astral.sh/uv/install.sh | sh`
3. Crea el entorno. Este comando crea la carpeta `.venv` e instala todo lo necesario. Si no tienes Python 3.12, uv lo
   descarga automáticamente y lo instala en `.venv` porque lo indica la propiedad `requires-python` del fichero `pyproject.toml`. 
Elige instalar el grupo de dependencias `desarrollo`:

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

### Conexión con Databricks: fichero .databrickscfg

La manera más directa de configurar la conexión con Databricks Free Edition es crear un fichero llamado 
`.databrickscfg` en tu carpeta *home* (carpeta de usuario del sistema operativo). En Windows, la carpeta *home* es 
`C:\Users\<tu_usuario>`. En macOS y Linux, es `/Users/<tu_usuario>` o `/home/<tu_usuario>`. Revisa que el fichero
no tenga ninguna extensión, ni siquiera `.txt` (el nombre completo del fichero debe ser `.databrickscfg` tal cual, y
no debería ser posible abrirlo fácilmente al hacer doble click porque no tiene extensión asociada).
Debes pegar el siguiente contenido:

```
[DBX_FREE_EDITION]
host = URL_de_tu_workspace_de_Databricks
serverless_compute_id = auto
token = tu_token_de_acceso_personal
```

* El nombre del perfil (`DBX_FREE_EDITION`) puede ser cualquiera, pero debe coincidir con el que pongas en la variable 
de entorno `DATABRICKS_CONFIG_PROFILE` que hay que configurar cuando vayas a ejecutar. Si pones `[DEFAULT]`, 
no hace falta configurar la variable de entorno. Se pueden configurar varios perfiles en el mismo fichero, uno por cada 
workspace de Databricks que quieras usar; por eso le ponemos un nombre distinto a `DEFAULT`.
* El host es la URL de tu workspace de Databricks, que será algo como `https://dbc-loquesea.cloud.databricks.com`. No pongas `/` al final.
* El `serverless_compute_id` es `auto` para la Free Edition, que solo tiene un cluster serverless.
* El token de acceso personal debes generarlo en tu workspace de Databricks y pegarlo en el fichero. Para generarlo, 
debes hacer click en el círculo de la esquina superior derecha -> *Settings -> User (mitad inferior del menú) ->
Developer -> Access Tokens -> click en el botón Manage -> Generate New Token*.


### La propiedad `EXECUTION_ENVIRONMENT` de config.json

Indica qué tipo de sesión de Spark debe crear la clase `FlujoDiario`:

| Dónde ejecutas el código | Valor | Sesión |
|---|---|---|
| En tu ordenador, con el grupo `desarrollo` | `"dbconnect"` | `DatabricksSession` |
| En tu ordenador, con el grupo `testing` | `"local"` | `SparkSession` |
| **En la plataforma de Databricks**, con el wheel instalado | `"local"` | `SparkSession` |

En la plataforma de Databricks la sesión ya está creada y no se utiliza `databricks-connect`. Por eso el wheel no lo
incluye entre sus dependencias, y debes cambiar el valor a `"local"` si subes el `config.json` a un volumen.
En cambio, cuando utilizamos databricks-connect, la sesión se crea en tu ordenador y se conecta con Databricks (se
denomina una `DatabricksSession`, no es una SparkSession ordinaria), así que el valor debe ser `"dbconnect"`.
Puesto que el paquete `databricks-connect` se utiliza solamente para desarrollar, no debe ser obligatorio tener esta
dependencia para poder ejecutar el wheel en un entorno productivo, y por eso no se incluye entre las dependencias
obligatorias del paquete. Tampoco se hace `import` de forma incondicional en el código, sino que el import se
lleva a cabo dentro de la rama de un `if` condicional cuando nos hemos asegurado de que `EXECUTION_ENVIRONMENT` es 
`"dbconnect"` (que no significa "queremos ejecutarlo en la plataforma de Databricks", sino "queremos ejecutar el código en
nuestro ordenador, conectándonos a Databricks").

### Ficheros de datos y tabla de salida

Usamos siempre **volúmenes** de Unity Catalog para los ficheros y **tablas manejadas** para el resultado.

* Los ficheros de datos `2023-01-01.json` y `2023-01-02.json` están en la carpeta `data` de este repositorio. 
  Súbelos a un volumen, por ejemplo creando un volumen llamado `datos` que esté asociado a la database 
  `default` que ya viene creada dentro del catálogo llamado  `workspace` que hay creado por defecto.
* Su ruta, que debes indicar en las variables `path_json_primer_dia` y `path_json_segundo_dia` del notebook, será
  `/Volumes/workspace/default/datos/2023-01-01.json` si has llamado "datos" al volumen, y has subido los datos a la
  raíz del volumen.
* Cuando `EXECUTION_ENVIRONMENT` es `"dbconnect"`, Spark lee los datos **desde Databricks** al hacer spark.read, 
así que deben estar en el volumen. En cambio, al leer con Python el `config.json`, es una ruta en tu ordenador (en tu disco local).
* Cuando subas el wheel a Databricks, sube también el `config.json` con `EXECUTION_ENVIRONMENT` a `"local"`, y las rutas de los ficheros apuntarán al volumen.
* La tabla de salida es la propiedad `output_table` de `config.json`, en formato `catalogo.esquema.tabla`. Lo más
cómodo es crearla en el catálogo `workspace` y en el esquema `default`, que ya vienen creados por defecto, y por tanto,
será algo como `workspace.default.tabla_salida`. No hace falta crearla previamente: el código la crea en la primera ingesta.
* La tabla es siempre una tabla **Delta Lake**, porque la operación `MERGE` y el liquid clustering lo necesitan. En Databricks,
Delta Lake es el formato por defecto. En cambio, el formato por defecto de Spark 4.2.0 en local es Parquet, y por eso nuestro
código crea la tabla de manera explícita con la clase `DeltaTable`.

## 4. Tests unitarios (opcional)

**Forma recomendada: grupo `testing`.** Un test unitario no debería depender de ningún sistema externo, así que lo adecuado
es ejecutarlos con `pyspark` en tu ordenador. Esto **sí requiere** instalar antes:

* El Java JDK 17, con la variable de entorno `JAVA_HOME` apuntando a su carpeta.
* Solo en Windows: `winutils.exe` y `hadoop.dll`, con la variable de entorno `HADOOP_HOME`, tal como se explica en el
  mensaje de bienvenida del foro.

```
uv sync --group testing
uv run --group testing pytest
```

El comando `uv sync` anterior desinstala `databricks-connect` del entorno virtual, y a continuación instala `pyspark` en él. 
El comando `uv run` ejecuta `pytest` dentro del entorno virtual creado por uv, con todas las dependencias necesarias. 
Los tests unitarios deben estar en la carpeta `tests` para que funcione el comando `uv run --group testing pytest`. 
Después, vuelve a `uv sync --group desarrollo` para seguir desarrollando con databricks-connect.

**Alternativa sencilla: grupo `desarrollo`.** Si no quieres instalar Java, puedes ejecutar los tests con
`databricks-connect`: `uv run --group desarrollo pytest`. **No es lo recomendado**: necesitan conexión, son más lentos y
consumen recursos de tu plataforma. Además, `test_ingesta_fichero` se omite, porque Databricks no puede leer un fichero que
está en tu ordenador.

Con el grupo `testing` también puedes ejecutar el notebook completo en tu ordenador, usando `"local"` como
`EXECUTION_ENVIRONMENT`, rutas de tu disco y un nombre de tabla sin catálogo (`esquema.tabla`). Además, debes descomentar y
ejecutar la celda del notebook que crea la sesión local con Delta Lake. La primera vez necesita conexión a internet, porque
descarga las bibliotecas de Delta Lake. Los datos se guardan en la carpeta `spark-warehouse`.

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

* El fichero wheel creado a partir del proyecto, en la carpeta `dist` que se crea al ejecutar `uv build --wheel`.
* El notebook relleno, con el nombre `actividad_spark.ipynb` (¡sin cambiarle el nombre!).
* Opcional: `test_ingesta.py` relleno. Los tests no pertenecen al paquete, y por eso se entregan aparte.
