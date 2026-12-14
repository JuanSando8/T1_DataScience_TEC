"""Big Data
   Tarea#1
   Juan Sandoval - Melissa Rojas

"""
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DateType, DoubleType, LongType, StringType, StructField, StructType,
)
from pyspark.sql import Window
from pyspark.sql import functions as F

ENTIDAD_CICLISTA = StructType([
    StructField("cedula", LongType()),
    StructField("nombre", StringType()),
    StructField("provincia", StringType()),
])
ENTIDAD_RUTA = StructType([
    StructField("codigo_ruta", LongType()),
    StructField("nombre_ruta", StringType()),
    StructField("kilometros", DoubleType()),
])
ENTIDAD_ACTIVIDAD = StructType([
    StructField("codigo_ruta", LongType()),
    StructField("cedula", LongType()),
    StructField("fecha", DateType()),
])


# --------------------------------------------------------------------------
# Carga
# --------------------------------------------------------------------------
def cargar_csv(spark: SparkSession, archivo: str, entidad: StructType) -> DataFrame:
    """Lee un CSV sin encabezado usando la entidad dada (sus columnas y tipos)."""
    return (
        spark.read
        .option("header", False)
        .option("dateFormat", "yyyy-MM-dd")
        .schema(entidad)
        .csv(archivo)
    )


# --------------------------------------------------------------------------
# Unión de los 3 CSV
# --------------------------------------------------------------------------
def unir_actividades_con_rutas(actividades: DataFrame, rutas: DataFrame) -> DataFrame:
    """Agrega nombre y kilómetros de la ruta a cada actividad."""
    rutas_unicas = rutas.dropDuplicates(["codigo_ruta"])
    return actividades.join(rutas_unicas, on="codigo_ruta", how="left")


def unir_datos(ciclistas: DataFrame, rutas: DataFrame, actividades: DataFrame) -> DataFrame:
    """LEFT JOIN desde ciclista: quien no tiene actividades se conserva (con
    nulos). Las actividades no se deduplican: repetir una ruta el mismo día
    cuenta como varios recorridos.
    """
    ciclistas_unicos = ciclistas.dropDuplicates(["cedula"])
    actividades_con_ruta = unir_actividades_con_rutas(actividades, rutas)
    return ciclistas_unicos.join(actividades_con_ruta, on="cedula", how="left").select(
        "cedula", "nombre", "provincia",
        "codigo_ruta", "nombre_ruta", "kilometros", "fecha",
    )


# --------------------------------------------------------------------------
# Agregaciones parciales
# --------------------------------------------------------------------------
def km_por_persona(unido: DataFrame) -> DataFrame:
    return (
        unido.groupBy("cedula", "nombre", "provincia")
        .agg(F.round(F.coalesce(F.sum("kilometros"), F.lit(0.0)), 2).alias("km_totales"))
    )


def km_por_provincia(unido: DataFrame) -> DataFrame:
    return (
        unido.groupBy("provincia")
        .agg(F.round(F.coalesce(F.sum("kilometros"), F.lit(0.0)), 2).alias("km_totales"))
        .orderBy("provincia")
    )


def km_por_dia(unido: DataFrame) -> DataFrame:
    return (
        unido.filter(F.col("fecha").isNotNull())
        .groupBy("fecha")
        .agg(F.round(F.coalesce(F.sum("kilometros"), F.lit(0.0)), 2).alias("km_totales"))
        .orderBy("fecha")
    )


def km_por_persona_dia(unido: DataFrame) -> DataFrame:
    return (
        unido.filter(F.col("fecha").isNotNull())
        .groupBy("cedula", "nombre", "provincia", "fecha")
        .agg(F.round(F.coalesce(F.sum("kilometros"), F.lit(0.0)), 2).alias("km_dia"))
    )


def promedio_diario_por_persona(km_persona_dia: DataFrame) -> DataFrame:
    return (
        km_persona_dia.groupBy("cedula", "nombre", "provincia")
        .agg(F.round(F.avg("km_dia"), 2).alias("promedio_diario_km"))
    )


# --------------------------------------------------------------------------
# Resultados finales
# --------------------------------------------------------------------------
def top_n_por_provincia(df: DataFrame, columna: str, n: int = 5) -> DataFrame:
    ventana = Window.partitionBy("provincia").orderBy(F.col(columna).desc(), F.col("cedula"))
    return (
        df.withColumn("posicion", F.row_number().over(ventana))
        .filter(F.col("posicion") <= n)
        .orderBy("provincia", "posicion")
    )


def top_por_total_km(km_personas: DataFrame, n: int = 5) -> DataFrame:
    return top_n_por_provincia(km_personas, "km_totales", n)


def top_por_promedio_diario(promedios: DataFrame, n: int = 5) -> DataFrame:
    con_actividad = promedios.filter(F.col("promedio_diario_km").isNotNull())
    return top_n_por_provincia(con_actividad, "promedio_diario_km", n)


# --------------------------------------------------------------------------
# Programa principal
# --------------------------------------------------------------------------
def main(argumentos):
    if len(argumentos) != 3:
        print("Uso: spark-submit programaestudiante.py ciclista.csv ruta.csv actividad.csv",
              file=sys.stderr)
        return 1

    spark = SparkSession.builder.appName("Tarea1").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    ciclistas = cargar_csv(spark, argumentos[0], ENTIDAD_CICLISTA)
    rutas = cargar_csv(spark, argumentos[1], ENTIDAD_RUTA)
    actividades = cargar_csv(spark, argumentos[2], ENTIDAD_ACTIVIDAD)

    unido = unir_datos(ciclistas, rutas, actividades)
    unido.orderBy("cedula", "fecha").show(unido.count(), truncate=False)
    print(f"Total de filas: {unido.count()}")

    por_persona = km_por_persona(unido)
    por_provincia = km_por_provincia(unido)
    por_dia = km_por_dia(unido)
    promedios = promedio_diario_por_persona(km_por_persona_dia(unido))

    print("Total de kilómetros por persona")
    por_persona.orderBy("cedula").show(por_persona.count(), truncate=False)
    print("Total de kilómetros por provincia")
    por_provincia.show(truncate=False)
    print("Total de kilómetros por día")
    por_dia.show(por_dia.count(), truncate=False)

    print("Top 5 por provincia según total de kilómetros")
    top_total = top_por_total_km(por_persona)
    top_total.show(top_total.count(), truncate=False)
    print("Top 5 por provincia según promedio diario de kilómetros")
    top_promedio = top_por_promedio_diario(promedios)
    top_promedio.show(top_promedio.count(), truncate=False)

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
