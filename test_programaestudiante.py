from datetime import date

import pytest
from pyspark.sql.types import (
    DateType, DoubleType, LongType, StringType, StructField, StructType,
)

from programaestudiante import (
    ENTIDAD_ACTIVIDAD, ENTIDAD_CICLISTA, ENTIDAD_RUTA,
    cargar_csv, km_por_dia, km_por_persona, km_por_persona_dia,
    km_por_provincia, promedio_diario_por_persona, top_n_por_provincia,
    top_por_promedio_diario, top_por_total_km, unir_actividades_con_rutas,
    unir_datos,
)

SCHEMA_UNIDO = StructType([
    StructField("cedula", LongType()),
    StructField("nombre", StringType()),
    StructField("provincia", StringType()),
    StructField("codigo_ruta", LongType()),
    StructField("nombre_ruta", StringType()),
    StructField("kilometros", DoubleType()),
    StructField("fecha", DateType()),
])
SCHEMA_KM_PERSONA = StructType([
    StructField("cedula", LongType()),
    StructField("nombre", StringType()),
    StructField("provincia", StringType()),
    StructField("km_totales", DoubleType()),
])
SCHEMA_KM_PERSONA_DIA = StructType([
    StructField("cedula", LongType()),
    StructField("nombre", StringType()),
    StructField("provincia", StringType()),
    StructField("fecha", DateType()),
    StructField("km_dia", DoubleType()),
])
SCHEMA_PROMEDIO = StructType([
    StructField("cedula", LongType()),
    StructField("nombre", StringType()),
    StructField("provincia", StringType()),
    StructField("promedio_diario_km", DoubleType()),
])


def crear_ciclistas(spark, datos):
    return spark.createDataFrame(datos, ENTIDAD_CICLISTA)


def crear_rutas(spark, datos):
    return spark.createDataFrame(datos, ENTIDAD_RUTA)


def crear_actividades(spark, datos):
    return spark.createDataFrame(datos, ENTIDAD_ACTIVIDAD)


def crear_unido(spark, datos):
    return spark.createDataFrame(datos, SCHEMA_UNIDO)


def filas(df):
    return [r.asDict() for r in df.collect()]


# --------------------------------------------------------------------------
# Carga
# --------------------------------------------------------------------------
def test_cargar_ciclistas(spark_session, tmp_path):
    archivo = tmp_path / "ciclista.csv"
    archivo.write_text("1,Ana Mora,San José\n2,Luis Soto,Cartago\n", encoding="utf-8")
    df = cargar_csv(spark_session, str(archivo), ENTIDAD_CICLISTA)
    assert df.columns == ["cedula", "nombre", "provincia"]
    assert df.count() == 2
    assert df.schema == ENTIDAD_CICLISTA
    assert df.filter(df.cedula == 1).first().nombre == "Ana Mora"


def test_cargar_rutas(spark_session, tmp_path):
    archivo = tmp_path / "ruta.csv"
    archivo.write_text("1,Irazú,32.0\n2,Arenal,45.2\n", encoding="utf-8")
    df = cargar_csv(spark_session, str(archivo), ENTIDAD_RUTA)
    assert df.columns == ["codigo_ruta", "nombre_ruta", "kilometros"]
    assert df.count() == 2
    assert df.filter(df.codigo_ruta == 2).first().kilometros == 45.2


def test_cargar_actividades(spark_session, tmp_path):
    archivo = tmp_path / "actividad.csv"
    archivo.write_text("1,100,2026-11-01\n2,100,2026-11-02\n", encoding="utf-8")
    df = cargar_csv(spark_session, str(archivo), ENTIDAD_ACTIVIDAD)
    assert df.columns == ["codigo_ruta", "cedula", "fecha"]
    assert df.count() == 2
    assert df.orderBy("fecha").first().fecha == date(2026, 11, 1)


def test_cargar_archivo_vacio(spark_session, tmp_path):
    archivo = tmp_path / "vacio.csv"
    archivo.write_text("", encoding="utf-8")
    df = cargar_csv(spark_session, str(archivo), ENTIDAD_CICLISTA)
    assert df.count() == 0
    assert df.columns == ["cedula", "nombre", "provincia"]


# --------------------------------------------------------------------------
# Unión de los datos
# --------------------------------------------------------------------------
def test_unir_datos_basico(spark_session):
    ciclistas = crear_ciclistas(spark_session, [(1, "John Doe", "San José")])
    rutas = crear_rutas(spark_session, [(100, "Route A", 25.5)])
    actividades = crear_actividades(spark_session, [(100, 1, date(2026, 5, 1))])
    resultado = unir_datos(ciclistas, rutas, actividades)
    assert resultado.count() == 1
    fila = resultado.first()
    assert fila.nombre == "John Doe"
    assert fila.nombre_ruta == "Route A"
    assert fila.kilometros == 25.5
    assert fila.fecha == date(2026, 5, 1)


def test_unir_datos_columnas(spark_session):
    ciclistas = crear_ciclistas(spark_session, [(1, "John Doe", "San José")])
    rutas = crear_rutas(spark_session, [(100, "Route A", 25.5)])
    actividades = crear_actividades(spark_session, [(100, 1, date(2026, 5, 1))])
    resultado = unir_datos(ciclistas, rutas, actividades)
    assert resultado.columns == [
        "cedula", "nombre", "provincia",
        "codigo_ruta", "nombre_ruta", "kilometros", "fecha",
    ]


def test_ciclista_sin_actividades_se_conserva(spark_session):
    ciclistas = crear_ciclistas(spark_session, [(1, "Ana", "Cartago"), (2, "Luis", "Cartago")])
    rutas = crear_rutas(spark_session, [(100, "Route A", 10.0)])
    actividades = crear_actividades(spark_session, [(100, 1, date(2026, 5, 1))])
    resultado = unir_datos(ciclistas, rutas, actividades)
    assert resultado.count() == 2
    sin_actividad = resultado.filter(resultado.cedula == 2).first()
    assert sin_actividad.nombre == "Luis"
    assert sin_actividad.codigo_ruta is None
    assert sin_actividad.kilometros is None
    assert sin_actividad.fecha is None


def test_misma_ruta_varias_veces_en_un_dia(spark_session):
    ciclistas = crear_ciclistas(spark_session, [(1, "Ana", "Cartago")])
    rutas = crear_rutas(spark_session, [(100, "Route A", 10.0)])
    actividades = crear_actividades(spark_session, [
        (100, 1, date(2026, 5, 1)),
        (100, 1, date(2026, 5, 1)),
        (100, 1, date(2026, 5, 1)),
    ])
    resultado = unir_datos(ciclistas, rutas, actividades)
    assert resultado.count() == 3


def test_ciclistas_duplicados_no_multiplican_filas(spark_session):
    ciclistas = crear_ciclistas(spark_session, [(1, "Ana", "Cartago"), (1, "Ana", "Cartago")])
    rutas = crear_rutas(spark_session, [(100, "Route A", 10.0)])
    actividades = crear_actividades(spark_session, [(100, 1, date(2026, 5, 1))])
    assert unir_datos(ciclistas, rutas, actividades).count() == 1


def test_rutas_duplicadas_no_multiplican_filas(spark_session):
    rutas = crear_rutas(spark_session, [(100, "Route A", 10.0), (100, "Route A", 10.0)])
    actividades = crear_actividades(spark_session, [(100, 1, date(2026, 5, 1))])
    assert unir_actividades_con_rutas(actividades, rutas).count() == 1


def test_actividad_con_ruta_inexistente(spark_session):
    rutas = crear_rutas(spark_session, [(100, "Route A", 10.0)])
    actividades = crear_actividades(spark_session, [(999, 1, date(2026, 5, 1))])
    resultado = unir_actividades_con_rutas(actividades, rutas)
    assert resultado.count() == 1
    assert resultado.first().kilometros is None


def test_actividad_de_cedula_inexistente_se_descarta(spark_session):
    ciclistas = crear_ciclistas(spark_session, [(1, "Ana", "Cartago")])
    rutas = crear_rutas(spark_session, [(100, "Route A", 10.0)])
    actividades = crear_actividades(spark_session, [(100, 2, date(2026, 5, 1))])
    resultado = unir_datos(ciclistas, rutas, actividades)
    assert resultado.count() == 1
    assert resultado.first().cedula == 1
    assert resultado.first().fecha is None


def test_unir_datos_sin_ciclistas(spark_session):
    ciclistas = crear_ciclistas(spark_session, [])
    rutas = crear_rutas(spark_session, [(100, "Route A", 10.0)])
    actividades = crear_actividades(spark_session, [(100, 1, date(2026, 5, 1))])
    assert unir_datos(ciclistas, rutas, actividades).count() == 0


# --------------------------------------------------------------------------
# Agregaciones parciales
# --------------------------------------------------------------------------
@pytest.fixture
def unido(spark_session):
    return crear_unido(spark_session, [
        (1, "Ana", "Cartago", 100, "A", 10.0, date(2026, 5, 1)),
        (1, "Ana", "Cartago", 101, "B", 20.0, date(2026, 5, 1)),
        (1, "Ana", "Cartago", 100, "A", 10.0, date(2026, 5, 2)),
        (2, "Luis", "Cartago", 101, "B", 20.0, date(2026, 5, 1)),
        (3, "Eva", "Heredia", 102, "C", 5.5, date(2026, 5, 2)),
        (4, "Sin Actividad", "Heredia", None, None, None, None),
    ])


def test_km_por_persona(unido):
    resultado = {f["cedula"]: f["km_totales"] for f in filas(km_por_persona(unido))}
    assert resultado == {1: 40.0, 2: 20.0, 3: 5.5, 4: 0.0}


def test_km_por_persona_conserva_datos_del_ciclista(unido):
    fila = km_por_persona(unido).filter("cedula = 1").first()
    assert fila.nombre == "Ana"
    assert fila.provincia == "Cartago"


def test_km_por_provincia(unido):
    resultado = {f["provincia"]: f["km_totales"] for f in filas(km_por_provincia(unido))}
    assert resultado == {"Cartago": 60.0, "Heredia": 5.5}


def test_km_por_dia(unido):
    resultado = {f["fecha"]: f["km_totales"] for f in filas(km_por_dia(unido))}
    assert resultado == {date(2026, 5, 1): 50.0, date(2026, 5, 2): 15.5}


def test_km_por_dia_ignora_ciclistas_sin_fecha(unido):
    assert km_por_dia(unido).count() == 2


def test_km_por_dia_orden_cronologico(unido):
    fechas = [f["fecha"] for f in filas(km_por_dia(unido))]
    assert fechas == sorted(fechas)


def test_km_por_persona_dia(unido):
    resultado = {(f["cedula"], f["fecha"]): f["km_dia"] for f in filas(km_por_persona_dia(unido))}
    assert resultado == {
        (1, date(2026, 5, 1)): 30.0,
        (1, date(2026, 5, 2)): 10.0,
        (2, date(2026, 5, 1)): 20.0,
        (3, date(2026, 5, 2)): 5.5,
    }


def test_promedio_diario_por_persona(spark_session):
    km_persona_dia = spark_session.createDataFrame([
        (1, "Ana", "Cartago", date(2026, 5, 1), 30.0),
        (1, "Ana", "Cartago", date(2026, 5, 2), 10.0),
        (2, "Luis", "Cartago", date(2026, 5, 1), 20.0),
    ], SCHEMA_KM_PERSONA_DIA)
    resultado = {f["cedula"]: f["promedio_diario_km"] for f in filas(promedio_diario_por_persona(km_persona_dia))}
    assert resultado == {1: 20.0, 2: 20.0}


def test_promedio_diario_varias_rutas_el_mismo_dia_cuentan_un_dia(unido):
    resultado = {f["cedula"]: f["promedio_diario_km"]
                 for f in filas(promedio_diario_por_persona(km_por_persona_dia(unido)))}
    assert resultado[1] == 20.0
    assert 4 not in resultado


def test_agregaciones_con_dataframe_vacio(spark_session):
    vacio = crear_unido(spark_session, [])
    assert km_por_persona(vacio).count() == 0
    assert km_por_provincia(vacio).count() == 0
    assert km_por_dia(vacio).count() == 0
    assert promedio_diario_por_persona(km_por_persona_dia(vacio)).count() == 0


def test_kilometros_nulos_cuentan_como_cero(spark_session):
    unido_nulo = crear_unido(spark_session, [
        (1, "Ana", "Cartago", 999, None, None, date(2026, 5, 1)),
    ])
    assert km_por_persona(unido_nulo).first().km_totales == 0.0
    assert km_por_dia(unido_nulo).first().km_totales == 0.0


# --------------------------------------------------------------------------
# Resultados finales
# --------------------------------------------------------------------------
def crear_km_personas(spark, datos):
    return spark.createDataFrame(datos, SCHEMA_KM_PERSONA)


def crear_promedios(spark, datos):
    return spark.createDataFrame(datos, SCHEMA_PROMEDIO)


def test_top_por_total_km_orden(spark_session):
    df = crear_km_personas(spark_session, [
        (1, "A", "Cartago", 10.0),
        (2, "B", "Cartago", 30.0),
        (3, "C", "Cartago", 20.0),
    ])
    resultado = filas(top_por_total_km(df))
    assert [f["cedula"] for f in resultado] == [2, 3, 1]
    assert [f["posicion"] for f in resultado] == [1, 2, 3]


def test_top_por_total_km_limita_a_n(spark_session):
    df = crear_km_personas(spark_session, [(i, f"P{i}", "Cartago", float(i)) for i in range(1, 9)])
    resultado = filas(top_por_total_km(df))
    assert len(resultado) == 5
    assert [f["cedula"] for f in resultado] == [8, 7, 6, 5, 4]


def test_top_por_total_km_n_personalizado(spark_session):
    df = crear_km_personas(spark_session, [(i, f"P{i}", "Cartago", float(i)) for i in range(1, 9)])
    assert top_por_total_km(df, 2).count() == 2


def test_top_por_total_km_separa_por_provincia(spark_session):
    df = crear_km_personas(spark_session, [
        (1, "A", "Cartago", 10.0),
        (2, "B", "Cartago", 50.0),
        (3, "C", "Heredia", 5.0),
        (4, "D", "Heredia", 7.0),
    ])
    resultado = filas(top_por_total_km(df, 1))
    assert {f["provincia"]: f["cedula"] for f in resultado} == {"Cartago": 2, "Heredia": 4}


def test_top_provincia_con_menos_de_n_ciclistas(spark_session):
    df = crear_km_personas(spark_session, [(1, "A", "Limón", 10.0)])
    assert top_por_total_km(df).count() == 1


def test_top_por_total_km_empate_desempata_por_cedula(spark_session):
    df = crear_km_personas(spark_session, [
        (3, "C", "Cartago", 10.0),
        (1, "A", "Cartago", 10.0),
        (2, "B", "Cartago", 10.0),
    ])
    assert [f["cedula"] for f in filas(top_por_total_km(df))] == [1, 2, 3]


def test_top_por_total_km_incluye_ciclista_con_cero(spark_session):
    df = crear_km_personas(spark_session, [
        (1, "A", "Limón", 0.0),
        (2, "B", "Cartago", 5.0),
    ])
    assert top_por_total_km(df).count() == 2


def test_top_por_total_km_dataframe_vacio(spark_session):
    df = crear_km_personas(spark_session, [])
    assert top_por_total_km(df).count() == 0


def test_top_por_promedio_diario_orden_y_limite(spark_session):
    df = crear_promedios(spark_session, [(i, f"P{i}", "Cartago", float(i)) for i in range(1, 9)])
    resultado = filas(top_por_promedio_diario(df))
    assert [f["cedula"] for f in resultado] == [8, 7, 6, 5, 4]


def test_top_por_promedio_diario_separa_por_provincia(spark_session):
    df = crear_promedios(spark_session, [
        (1, "A", "Cartago", 10.0),
        (2, "B", "Cartago", 50.0),
        (3, "C", "Heredia", 5.0),
    ])
    resultado = filas(top_por_promedio_diario(df, 1))
    assert {f["provincia"]: f["cedula"] for f in resultado} == {"Cartago": 2, "Heredia": 3}


def test_top_por_promedio_diario_excluye_promedios_nulos(spark_session):
    df = crear_promedios(spark_session, [
        (1, "A", "Limón", None),
        (2, "B", "Cartago", 5.0),
    ])
    resultado = filas(top_por_promedio_diario(df))
    assert [f["cedula"] for f in resultado] == [2]


def test_top_por_promedio_diario_empate(spark_session):
    df = crear_promedios(spark_session, [
        (2, "B", "Cartago", 10.0),
        (1, "A", "Cartago", 10.0),
    ])
    assert [f["cedula"] for f in filas(top_por_promedio_diario(df))] == [1, 2]


def test_top_por_promedio_diario_dataframe_vacio(spark_session):
    df = crear_promedios(spark_session, [])
    assert top_por_promedio_diario(df).count() == 0


def test_top_n_cero_devuelve_vacio(spark_session):
    df = crear_km_personas(spark_session, [(1, "A", "Cartago", 10.0)])
    assert top_n_por_provincia(df, "km_totales", 0).count() == 0


def test_flujo_completo_desde_csv(spark_session, tmp_path):
    (tmp_path / "ciclista.csv").write_text("1,Ana,Cartago\n2,Luis,Cartago\n3,Eva,Heredia\n", encoding="utf-8")
    (tmp_path / "ruta.csv").write_text("100,A,10.0\n101,B,20.0\n", encoding="utf-8")
    (tmp_path / "actividad.csv").write_text(
        "100,1,2026-05-01\n100,1,2026-05-01\n101,2,2026-05-01\n", encoding="utf-8")
    ciclistas = cargar_csv(spark_session, str(tmp_path / "ciclista.csv"), ENTIDAD_CICLISTA)
    rutas = cargar_csv(spark_session, str(tmp_path / "ruta.csv"), ENTIDAD_RUTA)
    actividades = cargar_csv(spark_session, str(tmp_path / "actividad.csv"), ENTIDAD_ACTIVIDAD)
    unido_df = unir_datos(ciclistas, rutas, actividades)
    top = filas(top_por_total_km(km_por_persona(unido_df)))
    cartago = [f["cedula"] for f in top if f["provincia"] == "Cartago"]
    assert cartago == [1, 2]
    assert [f["km_totales"] for f in top if f["provincia"] == "Cartago"] == [20.0, 20.0]
