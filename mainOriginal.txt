from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from numpy import sort
import pandas as pd
import duckdb as duck 
import language_tool_python
import polars as pl
from spellchecker import SpellChecker
import requests




#contant
areaGeneral:str = "general"

def textCorrection(text:str)->str:
    textSplit = text.split()

    for word in textSplit:
        if len(word) > 3:
            indexWord = textSplit.index(word)
            body = {"text": word, "language":"es"}
            response = requests.request("POST","https://api.languagetool.org/v2/check",data=body)
            correction = response.json()['matches'][0]["replacements"][0]["value"]
            textSplit[indexWord] = correction 
    return ' '.join(textSplit)

app = FastAPI()


origins = [
    "http://localhost:3000",
    "http://127.0.0.1:3000",
]

servicios = {
    "Gestion_Sanitaria": "Gestión Sanitaria",
    "Gestion_de_Riesgos": "Gestión de Riesgos",
    "Gestion_de_Siniestros": "Gestión de Siniestros",
    "Seguridad_Ciudadana": "Seguridad Ciudadana",
        "Servicio_Militar": "Servicio Militar",
    "Servicios_Municipales": "Servicios Municipales",
    "Transito_y_Movilidad": "Tránsito y Movilidad"
    }


app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
@app.get("/")
def root():
    df = pd.read_parquet("Data.parquet")

    df_group = (df.groupby(["Provincia","Servicio"],observed=True,as_index=False)
            .size())
    df_group_tipo = df_group.loc[df_group.Servicio == 'Gestión Sanitaria' , :]

    df_group_tipo = df_group_tipo.rename(columns={"Provincia": 'name', 'size': 'value'}) 

    df_dict = df_group_tipo.to_dict(orient = 'records')

    print(df_dict)

    return df_dict


@app.get("/datamap/{year}")
def datamap(year):
    data = duck.read_parquet("Data.parquet")
    
    #Servicios group by Provincia
    result_map = duck.sql("""    
    SELECT
        Provincia,
        COUNT(*) AS value,
    FROM 
        data
    WHERE
        YEAR(Fecha) = {} 
    GROUP BY 
        Provincia,
    """.format(year)).pl().rename({'Provincia':'name'})

     
    resultMapJson = result_map.to_dicts()
    return resultMapJson


@app.get("/datamap/{year}/max")
def datamapmax(year):
    data = duck.read_parquet("Data.parquet")
    
    #Servicios group by Provincia
    result_map = duck.sql("""    
    SELECT
        Provincia,
        COUNT(*) AS value,
    FROM 
        data
    WHERE
        YEAR(Fecha) = {} 
    GROUP BY 
        Provincia,
        YEAR(Fecha)
    ORDER BY 
        value DESC
    """.format(year)).pl()
    print(result_map)
    max = result_map.row(0)[1]
    return max


@app.get("/DataGeneralServicios/{area}/{year}")
def datasGeneralervicios(area:str,year):
    data = duck.read_parquet("Data.parquet")
    #Servicios set by Provincia
    if area != "general":
        data_servicios = duck.sql("""   
        SELECT 
            Servicio,
            COUNT(*) AS value,
            MONTH(Fecha) AS Mes
        FROM 
            data
        WHERE
            YEAR(Fecha) = {FilterYear} 
            AND Provincia = '{ProvinciaFilter}'
        GROUP BY 
            Servicio,
            MONTH(Fecha)
        ORDER BY
            Mes ASC 
            """.format(FilterYear = year, ProvinciaFilter=area)
        ).pl().rename({'Servicio' : 'name'})
        #data_servicios_filter = data_servicios.filter(
        #"        pl.col("Año") == 2025
       # )
        data_servicios_pivot = data_servicios.pivot(on = 'name' , index = 'Mes', values = 'value').to_dict(as_series=False)
        data_servicios_pivot = dict(sorted(data_servicios_pivot.items()))
        return data_servicios_pivot

    else:
        data_servicios = duck.sql("""   
        SELECT 
            Servicio,
            COUNT(*) AS value,
            MONTH(Fecha) AS Mes
        FROM 
            data
        WHERE
            YEAR(Fecha) = {FilterYear} 
        GROUP BY 
            Servicio,
            MONTH(Fecha)
        ORDER BY
            Mes ASC 
            """.format(FilterYear = year)
        ).pl().rename({'Servicio' : 'name'})
        #data_servicios_filter = data_servicios.filter(
        #"        pl.col("Año") == 2025
       # )
        data_servicios_pivot = data_servicios.pivot(on = 'name' , index = 'Mes', values = 'value').to_dict(as_series=False)
        data_servicios_pivot = dict(sorted(data_servicios_pivot.items()))
        return data_servicios_pivot





@app.get("/datasubservicios/{subservicio}/{area}/{year}")
async def DataSubservicios(subservicio,area,year):
    print(area)
    filterServices = servicios[subservicio] 
    data = duck.read_parquet("data.parquet")
    if area != "general":
        data_filter = duck.sql("""
        SELECT
            Subtipo,
            COUNT(*) AS value
        FROM
            data
        WHERE
            YEAR(Fecha) = {año} 
            AND Servicio = '{servicio}' 
            AND Provincia = '{ProvinciaFilter}' 
        GROUP BY
            Subtipo,
            YEAR(Fecha)
        ORDER BY
            value DESC
        """.format(año=year,servicio=filterServices,ProvinciaFilter=area)).pl()
        response = data_filter.to_dict(as_series=False)

        return response
    
    else: 
            data_filter = duck.sql("""
            SELECT
                Subtipo,
                COUNT(*) AS value
            FROM
                data
            WHERE
                YEAR(Fecha) = {año} 
                AND Servicio = '{servicio}' 
            GROUP BY
                Subtipo,
                YEAR(Fecha)
            ORDER BY
                value DESC
            """.format(año=year,servicio=filterServices)).pl()
            response = data_filter.to_dict(as_series=False)

            return response

@app.get("/CountDataGeneralServicios/{year}/{area}")
async def CountServices(year,area):

    data = duck.read_parquet("data.parquet")
    if area != "general":
        data_filter = duck.sql("""
            select
                servicio,
                count(*) as value
            from 
                data
            where
                year(fecha) = {filteryear}
                and provincia = '{provinciafilter}'
            group by
                servicio
            order by
                servicio asc 
                """.format(filteryear=year,provinciafilter=area)).pl().to_dict(as_series=False)
        return data_filter
    else:
        data_filter = duck.sql("""
            SELECT
                Servicio,
                COUNT(*) AS value
            FROM 
                data
            WHERE
                YEAR(Fecha) = {filteryear}
            GROUP BY
                Servicio
            ORDER BY
                Servicio ASC 
                """.format(filteryear=year)).pl().to_dict(as_series=False)
        return data_filter

@app.get("/totalcall/{area}")
async def totalCall(area):

    data = duck.read_parquet("data.parquet")
    if area == areaGeneral:
        data_filter = duck.sql("""
            SELECT
                YEAR(Fecha) AS Year,
                COUNT(*) AS value
            FROM 
                data
            GROUP BY 
                YEAR(Fecha) 
             ORDER BY
                Year ASC 
                """).pl().to_dict(as_series=False)
        return data_filter
    else:
        data_filter = duck.sql("""
            SELECT
                YEAR(Fecha) AS Year,
                COUNT(*) AS value
            FROM 
                data
            WHERE 
                Provincia = '{areafilter}'
            GROUP BY 
                YEAR(Fecha) 
             ORDER BY
                Year ASC 
                """.format(areafilter=area)).pl().to_dict(as_series=False)
        return data_filter
