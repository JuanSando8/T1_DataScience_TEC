TAREA #1 - BIG DATA
Top 5 de ciclistas por provincia con Apache Spark (PySpark)

Autores: Juan Sandoval y Melissa Rojas
Fecha de entrega: lunes 14 de diciembre de 2026


1. DESCRIPCION

Este proyecto carga tres archivos CSV (ciclistas, rutas y actividades), los une
y calcula, para cada provincia, el top 5 de ciclistas segun:

  a) el total de kilometros recorridos, y
  b) el promedio diario de kilometros recorridos.

El proyecto incluye pruebas unitarias con pytest que validan la carga de datos,
la union, las agregaciones parciales y los resultados finales.


2. CONTENIDO DE LA CARPETA

  Dockerfile                    Configuracion para crear el contenedor
  programaestudiante.py         Programa principal y funciones
  conftest.py                   Configuracion de Spark para las pruebas
  test_programaestudiante.py    Pruebas unitarias (39 pruebas)
  ciclista.csv                  Datos de ciclistas (cedula, nombre, provincia)
  ruta.csv                      Datos de rutas (codigo, nombre, kilometros)
  actividad.csv                 Datos de actividades (codigo de ruta, cedula, fecha)
  README.txt                    Este manual

Los CSV no tienen fila de encabezado y mantienen el orden de columnas indicado
arriba. Las fechas usan el formato YYYY-MM-DD.


3. REQUISITOS

  - Docker Desktop instalado y abierto (debe estar corriendo antes de usar los
    comandos).
  - No es necesario instalar Python, Java ni Spark: todo viene dentro del
    contenedor.


4. CREAR LA IMAGEN DE DOCKER

Abrir una terminal (PowerShell en Windows) dentro de la carpeta del proyecto y
ejecutar:

  docker build -t t1-ciclistas .

El punto final es parte del comando. La primera vez tarda unos minutos porque
descarga e instala Python, Java, PySpark y pytest.


5. EJECUTAR EL PROGRAMA PRINCIPAL

Opcion A: una sola linea, sin entrar al contenedor

  docker run --rm t1-ciclistas spark-submit programaestudiante.py ciclista.csv ruta.csv actividad.csv

Opcion B: entrando al contenedor

  docker run -it --rm -v "${PWD}:/t1" t1-ciclistas

Esto abre una terminal dentro del contenedor (el prompt cambia a algo como
root@xxxxxxxx:/t1#). Ahi ejecutar:

  spark-submit programaestudiante.py ciclista.csv ruta.csv actividad.csv

Para salir del contenedor escribir: exit

Nota: la opcion B funciona en PowerShell. En Mac o Linux se usa "$(pwd)" en
lugar de ${PWD}.


6. SALIDA DEL PROGRAMA

El programa imprime, en este orden:

  1. La tabla con la union de los tres CSV y el total de filas.
  2. Total de kilometros por persona.
  3. Total de kilometros por provincia.
  4. Total de kilometros por dia.
  5. Top 5 por provincia segun total de kilometros.
  6. Top 5 por provincia segun promedio diario de kilometros.

Los rankings incluyen la columna "posicion" (1 a 5 dentro de cada provincia).


7. EJECUTAR LAS PRUEBAS UNITARIAS

Sin entrar al contenedor:

  docker run --rm t1-ciclistas pytest

Dentro del contenedor:

  pytest

El resultado esperado es "39 passed". La ejecucion tarda cerca de un minuto
porque Spark se inicia varias veces.


8. ORGANIZACION DEL CODIGO

Las funciones estan en programaestudiante.py, divididas por responsabilidad:

  Carga
    cargar_csv                      Lee un CSV sin encabezado con su esquema.

  Union de los datos
    unir_actividades_con_rutas      Agrega nombre y kilometros de la ruta a
                                    cada actividad.
    unir_datos                      Une ciclistas, rutas y actividades.

  Agregaciones parciales
    km_por_persona                  Total de kilometros por ciclista.
    km_por_provincia                Total de kilometros por provincia.
    km_por_dia                      Total de kilometros por dia.
    km_por_persona_dia              Kilometros de cada ciclista por dia
                                    (paso intermedio del promedio diario).
    promedio_diario_por_persona     Promedio diario de kilometros por ciclista.

  Resultados finales
    top_n_por_provincia             Top N por provincia segun una columna.
    top_por_total_km                Top N segun total de kilometros.
    top_por_promedio_diario         Top N segun promedio diario.

Las pruebas (test_programaestudiante.py) estan agrupadas en las mismas secciones:
carga, union, agregaciones parciales y resultados finales. Las pruebas de
agregaciones y de rankings parten de dataframes creados en memoria, sin
depender de la union de los datos.


9. DECISIONES DE DISENO

  - Union: se parte de los ciclistas con un LEFT JOIN, por lo que un ciclista
    sin actividades se conserva con valores nulos. Las actividades no se
    eliminan por duplicado: repetir la misma ruta el mismo dia cuenta como
    varios recorridos. Las actividades de una cedula que no existe en el
    archivo de ciclistas se descartan.

  - Promedio diario: se calcula como el promedio de los kilometros recorridos
    en los dias en que el ciclista tuvo actividad. Si hizo varias rutas en un
    mismo dia, los kilometros se suman y ese dia cuenta una sola vez.

  - Ciclistas sin actividades: aparecen con 0 kilometros en el ranking por
    total. En el ranking por promedio diario no aparecen, porque su promedio
    no esta definido.

  - Empates: si dos ciclistas tienen el mismo valor, se ordenan por cedula
    para que el resultado siempre sea el mismo.

  - Provincias con menos de 5 ciclistas muestran solo los que existan.

  - Los kilometros se redondean a 2 decimales en las agregaciones.


10. SOLUCION DE PROBLEMAS

  - "docker: command not found" o "Cannot connect to the Docker daemon":
    Docker Desktop no esta instalado o no esta abierto.

  - "Dockerfile not found": el archivo debe llamarse exactamente "Dockerfile"
    (sin .txt) y la terminal debe estar dentro de la carpeta del proyecto.

  - "invalid reference format" al usar -v en PowerShell: escribir el argumento
    completo entre comillas, como "${PWD}:/t1".

  - Si se modifica el codigo y se usan los comandos de una sola linea (opciones
    sin -v), volver a ejecutar "docker build -t t1-ciclistas ." para que la
    imagen incluya los cambios.