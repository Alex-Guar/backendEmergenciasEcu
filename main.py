import os
import logging
import requests

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import duckdb as duck
import polars as pl

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("api")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_PATH = os.path.join(BASE_DIR, "Data.parquet")

areaGeneral: str = "general"

servicios = {
    "Gestion_Sanitaria": "Gestión Sanitaria",
    "Gestion_de_Riesgos": "Gestión de Riesgos",
    "Gestion_de_Siniestros": "Gestión de Siniestros",
    "Seguridad_Ciudadana": "Seguridad Ciudadana",
    "Servicio_Militar": "Servicio Militar",
    "Servicios_Municipales": "Servicios Municipales",
    "Transito_y_Movilidad": "Tránsito y Movilidad",
}


class TextIn(BaseModel):
    text: str


def textCorrection(text: str) -> str:
    try:
        textSplit = text.split()
        for i, word in enumerate(textSplit):
            if len(word) > 3:
                body = {"text": word, "language": "es"}
                response = requests.post("https://api.languagetool.org/v2/check", data=body, timeout=5)
                if response.status_code == 200:
                    matches = response.json().get("matches", [])
                    if matches and matches[0].get("replacements"):
                        correction = matches[0]["replacements"][0]["value"]
                        textSplit[i] = correction
        return " ".join(textSplit)
    except Exception as e:
        logger.error("Error en servicio de corrección: %s", e)
        return text


app = FastAPI()

origins_env = os.getenv("ALLOWED_ORIGINS", "http://localhost:3000,http://127.0.0.1:3000")
origins = [origin.strip() for origin in origins_env.split(",")]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
def load_data():
    if not os.path.exists(DATA_PATH):
        logger.error("No se encontró el archivo de datos en %s", DATA_PATH)
        raise RuntimeError(f"Archivo de datos no encontrado: {DATA_PATH}")
    duck.sql(f"CREATE OR REPLACE VIEW data AS SELECT * FROM read_parquet('{DATA_PATH}')")
    logger.info("Datos cargados exitosamente desde %s", DATA_PATH)


def get_servicio_or_404(subservicio: str) -> str:
    filtro = servicios.get(subservicio)
    if filtro is None:
        raise HTTPException(status_code=404, detail="Servicio no encontrado")
    return filtro


@app.get("/")
def root():
    result = duck.sql(
        """
        SELECT
            Provincia AS name,
            COUNT(*) AS value
        FROM data
        WHERE Servicio = 'Gestión Sanitaria'
        GROUP BY Provincia
        """
    ).pl()
    return result.to_dicts()


@app.get("/datamap/{year}")
def datamap(year: int):
    result_map = duck.sql(
        """
        SELECT
            Provincia AS name,
            COUNT(*) AS value
        FROM data
        WHERE YEAR(Fecha) = ?
        GROUP BY Provincia
        """,
        params=[year],
    ).pl()
    return result_map.to_dicts()


@app.get("/datamap/{year}/max")
def datamapmax(year: int):
    result_map = duck.sql(
        """
        SELECT
            Provincia,
            COUNT(*) AS value
        FROM data
        WHERE YEAR(Fecha) = ?
        GROUP BY Provincia, YEAR(Fecha)
        ORDER BY value DESC
        """,
        params=[year],
    ).pl()

    if result_map.height == 0:
        raise HTTPException(status_code=404, detail="No hay datos para ese año")

    return result_map.row(0)[1]


@app.get("/DataGeneralServicios/{area}/{year}")
def datasGeneralervicios(area: str, year: int):
    if area != areaGeneral:
        data_servicios = duck.sql(
            """
            SELECT
                Servicio AS name,
                COUNT(*) AS value,
                MONTH(Fecha) AS Mes
            FROM data
            WHERE YEAR(Fecha) = ? AND Provincia = ?
            GROUP BY Servicio, MONTH(Fecha)
            ORDER BY Mes ASC
            """,
            params=[year, area],
        ).pl()
    else:
        data_servicios = duck.sql(
            """
            SELECT
                Servicio AS name,
                COUNT(*) AS value,
                MONTH(Fecha) AS Mes
            FROM data
            WHERE YEAR(Fecha) = ?
            GROUP BY Servicio, MONTH(Fecha)
            ORDER BY Mes ASC
            """,
            params=[year],
        ).pl()

    if data_servicios.height == 0:
        return {}

    data_servicios_pivot = data_servicios.pivot(on="name", index="Mes", values="value").to_dict(as_series=False)
    return dict(sorted(data_servicios_pivot.items()))


@app.get("/datasubservicios/{subservicio}/{area}/{year}")
async def DataSubservicios(subservicio: str, area: str, year: int):
    filterServices = get_servicio_or_404(subservicio)

    if area != areaGeneral:
        data_filter = duck.sql(
            """
            SELECT
                Subtipo,
                COUNT(*) AS value
            FROM data
            WHERE YEAR(Fecha) = ? AND Servicio = ? AND Provincia = ?
            GROUP BY Subtipo, YEAR(Fecha)
            ORDER BY value DESC
            """,
            params=[year, filterServices, area],
        ).pl()
    else:
        data_filter = duck.sql(
            """
            SELECT
                Subtipo,
                COUNT(*) AS value
            FROM data
            WHERE YEAR(Fecha) = ? AND Servicio = ?
            GROUP BY Subtipo, YEAR(Fecha)
            ORDER BY value DESC
            """,
            params=[year, filterServices],
        ).pl()

    return data_filter.to_dict(as_series=False)


@app.get("/CountDataGeneralServicios/{year}/{area}")
async def CountServices(year: int, area: str):
    if area != areaGeneral:
        data_filter = duck.sql(
            """
            SELECT
                Servicio,
                COUNT(*) AS value
            FROM data
            WHERE YEAR(Fecha) = ? AND Provincia = ?
            GROUP BY Servicio
            ORDER BY Servicio ASC
            """,
            params=[year, area],
        ).pl()
    else:
        data_filter = duck.sql(
            """
            SELECT
                Servicio,
                COUNT(*) AS value
            FROM data
            WHERE YEAR(Fecha) = ?
            GROUP BY Servicio
            ORDER BY Servicio ASC
            """,
            params=[year],
        ).pl()

    return data_filter.to_dict(as_series=False)


@app.get("/totalcall/{area}")
async def totalCall(area: str):
    if area == areaGeneral:
        data_filter = duck.sql(
            """
            SELECT
                YEAR(Fecha) AS Year,
                COUNT(*) AS value
            FROM data
            GROUP BY YEAR(Fecha)
            ORDER BY Year ASC
            """
        ).pl()
    else:
        data_filter = duck.sql(
            """
            SELECT
                YEAR(Fecha) AS Year,
                COUNT(*) AS value
            FROM data
            WHERE Provincia = ?
            GROUP BY YEAR(Fecha)
            ORDER BY Year ASC
            """,
            params=[area],
        ).pl()

    return data_filter.to_dict(as_series=False)


@app.post("/correct-text")
def correct_text_endpoint(payload: TextIn):
    if not payload.text.strip():
        raise HTTPException(status_code=400, detail="Texto requerido")
    return {"corrected_text": textCorrection(payload.text)}
