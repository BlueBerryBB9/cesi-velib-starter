import os

import pandas as pd
import requests
import streamlit as st
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from streamlit_autorefresh import st_autorefresh

from recommendations import geocode_address, nearest_station

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "velib")
REFRESH_SECONDS = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "30"))

st.set_page_config(
    page_title="Vélib' — disponibilité des stations",
    page_icon="🚲",
    layout="wide",
)
st_autorefresh(interval=REFRESH_SECONDS * 1000, key="dashboard_refresh")


@st.cache_resource
def get_mongo_client(uri):
    return MongoClient(uri, serverSelectionTimeoutMS=5000, connectTimeoutMS=5000)


@st.cache_data(ttl=REFRESH_SECONDS)
def load_dashboard_data(uri, database_name):
    client = get_mongo_client(uri)
    client.admin.command("ping")
    database = client[database_name]
    stations = list(
        database.stations.find(
            {},
            {
                "_id": 0,
                "station_id": 1,
                "stationCode": 1,
                "name": 1,
                "lat": 1,
                "lon": 1,
                "capacity": 1,
                "num_bikes_available": 1,
                "num_docks_available": 1,
                "mechanical_bikes_available": 1,
                "ebike_bikes_available": 1,
                "is_installed": 1,
                "is_renting": 1,
                "is_returning": 1,
                "last_reported": 1,
                "collected_at": 1,
            },
        ).sort("name", 1)
    )
    changes = list(
        database.station_history.find(
            {},
            {
                "_id": 0,
                "station_id": 1,
                "name": 1,
                "num_bikes_available": 1,
                "num_docks_available": 1,
                "collected_at": 1,
            },
        )
        .sort("collected_at", -1)
        .limit(100)
    )
    return stations, changes


def numeric_total(rows, field):
    return sum(
        value for row in rows if isinstance((value := row.get(field)), (int, float))
    )


def apply_filters(rows, search, condition):
    filtered = rows
    if search:
        normalized_search = search.casefold()
        filtered = [
            row
            for row in filtered
            if normalized_search
            in f"{row.get('name') or ''} {row.get('station_id') or ''} "
            f"{row.get('stationCode') or ''}".casefold()
        ]

    if condition == "Vélos disponibles":
        filtered = [
            row for row in filtered if (row.get("num_bikes_available") or 0) > 0
        ]
    elif condition == "Station vide":
        filtered = [row for row in filtered if row.get("num_bikes_available") == 0]
    elif condition == "Sans bornette libre":
        filtered = [row for row in filtered if row.get("num_docks_available") == 0]
    elif condition == "Ne loue pas":
        filtered = [row for row in filtered if row.get("is_renting") == 0]
    return filtered


def to_table(rows, fields):
    return pd.DataFrame(
        [{field: row.get(field) for field in fields} for row in rows],
        columns=fields,
    )


st.title("🚲 Vélib' Métropole")
st.caption("Disponibilité des stations · états courants enregistrés dans MongoDB")

with st.sidebar:
    st.header("Filtres")
    station_search = st.text_input(
        "Rechercher une station", placeholder="Nom, ID ou code"
    )
    station_condition = st.selectbox(
        "Afficher",
        [
            "Toutes les stations",
            "Vélos disponibles",
            "Station vide",
            "Sans bornette libre",
            "Ne loue pas",
        ],
    )
    if st.button("Actualiser maintenant", use_container_width=True):
        load_dashboard_data.clear()

changes = []
try:
    stations, changes = load_dashboard_data(MONGO_URI, MONGO_DATABASE)
except PyMongoError as error:
    st.error(f"MongoDB est indisponible : {error}")
    st.info(
        "Vérifiez que les conteneurs tournent et que le pipeline a écrit des données."
    )
    st.stop()

if not stations:
    st.info(
        "Aucune station n'est encore enregistrée. Lancez le DAG Airflow puis actualisez."
    )
    st.stop()

total_bikes = numeric_total(stations, "num_bikes_available")
total_mechanical = numeric_total(stations, "mechanical_bikes_available")
total_ebikes = numeric_total(stations, "ebike_bikes_available")
total_docks = numeric_total(stations, "num_docks_available")
empty_count = sum(row.get("num_bikes_available") == 0 for row in stations)
not_renting_count = sum(row.get("is_renting") == 0 for row in stations)

metric_columns = st.columns(5)
metric_columns[0].metric("Stations suivies", f"{len(stations):,}")
metric_columns[1].metric("Vélos disponibles", f"{total_bikes:,}")
metric_columns[2].metric("Vélos mécaniques", f"{total_mechanical:,}")
metric_columns[3].metric("Vélos électriques", f"{total_ebikes:,}")
metric_columns[4].metric("Bornettes libres", f"{total_docks:,}")

st.caption(
    f"{empty_count} station(s) vide(s) · {not_renting_count} station(s) "
    f"ne louant pas · actualisation automatique toutes les {REFRESH_SECONDS} s"
)

filtered_stations = apply_filters(stations, station_search, station_condition)
station_fields = [
    "station_id",
    "stationCode",
    "name",
    "num_bikes_available",
    "mechanical_bikes_available",
    "ebike_bikes_available",
    "num_docks_available",
    "capacity",
    "is_installed",
    "is_renting",
    "is_returning",
    "collected_at",
]
map_rows = [
    {"lat": row.get("lat"), "lon": row.get("lon"), "name": row.get("name")}
    for row in filtered_stations
    if isinstance(row.get("lat"), (int, float))
    and isinstance(row.get("lon"), (int, float))
]

recommendation_tab, stations_tab, map_tab, changes_tab = st.tabs(
    ["Recommandation", "Stations", "Carte", "Derniers changements"]
)
with recommendation_tab:
    st.subheader("Trouver un vélo près d'une adresse")
    st.caption(
        "L'adresse saisie est transmise au service public de géocodage "
        "de la Géoplateforme (IGN)."
    )
    with st.form("bike_recommendation_form"):
        address = st.text_input("Adresse", placeholder="Ex. 10 rue de Rivoli, Paris")
        submitted = st.form_submit_button("Rechercher les stations les plus proches")

    if submitted:
        st.session_state.pop("bike_recommendation", None)
        try:
            latitude, longitude = geocode_address(address)
        except requests.RequestException as error:
            st.error(f"Le service de géocodage est indisponible : {error}")
        except ValueError as error:
            st.error(str(error))
        else:
            st.session_state["bike_recommendation"] = {
                "address": address.strip(),
                "latitude": latitude,
                "longitude": longitude,
            }

    recommendation = st.session_state.get("bike_recommendation")
    if recommendation:
        st.caption(
            f"Stations les plus proches de « {recommendation['address']} » "
            "(distance à vol d'oiseau)."
        )
        bike_columns = st.columns(2)
        for column, title, bike_field in (
            (bike_columns[0], "Vélo mécanique", "mechanical_bikes_available"),
            (bike_columns[1], "Vélo électrique", "ebike_bikes_available"),
        ):
            station, distance_km = nearest_station(
                stations,
                recommendation["latitude"],
                recommendation["longitude"],
                bike_field,
            )
            with column:
                st.markdown(f"#### {title}")
                if station is None:
                    st.info(f"Aucune station avec {title.lower()} disponible.")
                    continue
                st.write(f"**{station.get('name') or 'Station sans nom'}**")
                st.metric("Vélos disponibles", f"{station[bike_field]:,}")
                if distance_km is not None:
                    distance_text = (
                        f"{distance_km * 1000:.0f} m"
                        if distance_km < 1
                        else f"{distance_km:.2f} km"
                    )
                    st.caption(f"À {distance_text}")

with stations_tab:
    st.subheader(f"Stations ({len(filtered_stations)})")
    if filtered_stations:
        st.dataframe(
            to_table(filtered_stations, station_fields),
            use_container_width=True,
            hide_index=True,
            column_config={
                "station_id": st.column_config.TextColumn("ID"),
                "stationCode": st.column_config.TextColumn("Code"),
                "name": st.column_config.TextColumn("Station"),
                "num_bikes_available": st.column_config.NumberColumn("Vélos"),
                "mechanical_bikes_available": st.column_config.NumberColumn(
                    "Mécaniques"
                ),
                "ebike_bikes_available": st.column_config.NumberColumn("Électriques"),
                "num_docks_available": st.column_config.NumberColumn(
                    "Bornettes libres"
                ),
                "capacity": st.column_config.NumberColumn("Capacité"),
                "is_installed": st.column_config.NumberColumn("Installée"),
                "is_renting": st.column_config.NumberColumn("Loue"),
                "is_returning": st.column_config.NumberColumn("Retours"),
                "collected_at": st.column_config.TextColumn("Dernière collecte"),
            },
        )
    else:
        st.info("Aucune station ne correspond aux filtres.")

with map_tab:
    st.subheader("Carte des stations filtrées")
    if map_rows:
        st.map(pd.DataFrame(map_rows), latitude="lat", longitude="lon")
    else:
        st.info("Aucune coordonnée disponible pour les stations filtrées.")

with changes_tab:
    st.subheader("100 derniers changements enregistrés")
    if changes:
        st.dataframe(
            to_table(
                changes,
                [
                    "collected_at",
                    "station_id",
                    "name",
                    "num_bikes_available",
                    "num_docks_available",
                ],
            ),
            use_container_width=True,
            hide_index=True,
            column_config={
                "collected_at": st.column_config.TextColumn("Collecté le"),
                "station_id": st.column_config.TextColumn("ID station"),
                "name": st.column_config.TextColumn("Station"),
                "num_bikes_available": st.column_config.NumberColumn("Vélos"),
                "num_docks_available": st.column_config.NumberColumn(
                    "Bornettes libres"
                ),
            },
        )
    else:
        st.info("Aucun changement n'a encore été enregistré.")
