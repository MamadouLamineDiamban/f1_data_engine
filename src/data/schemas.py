"""
Schemas des tables de la couche processed.

Chaque table est validee juste avant l'ecriture du Parquet : si un controle
echoue, rien n'est ecrit et l'erreur liste toutes les lignes fautives
(validation "lazy").
"""
from pandera.pandas import Check, Column, DataFrameSchema

FIRST_SEASON = 1950

DRIVERS_SCHEMA = DataFrameSchema(
    {
        "driverId": Column(str, unique=True, nullable=False),
        "permanentNumber": Column(str, nullable=True, required=False),
        "code": Column(str, Check.str_length(3, 3), nullable=True, required=False),
        "dateOfBirth": Column("datetime64[ns]", nullable=True),
        # Pilotes d'essais libres seulement (Drugovich, O'Ward...) : l'API ne donne pas leur nationalite
        "nationality": Column(str, nullable=True),
        "full_name": Column(str, Check.str_length(min_value=3), nullable=False),
    },
    strict=False,
    coerce=False,
    name="drivers",
)

CIRCUITS_SCHEMA = DataFrameSchema(
    {
        "circuitId": Column(str, unique=True, nullable=False),
        "circuitName": Column(str, nullable=False),
        "latitude": Column(float, Check.in_range(-90, 90), nullable=False),
        "longitude": Column(float, Check.in_range(-180, 180), nullable=False),
        "city": Column(str, nullable=False),
        "country": Column(str, nullable=False),
    },
    strict=False,
    name="circuits",
)

def _one_car_per_position(df):
    """Vrai pour chaque ligne dont la place n'est occupee que par une seule voiture dans sa course."""
    cars = df.groupby(["season", "round", "position"])["number"].transform("nunique")
    return cars.isna() | (cars == 1)


RESULTS_SCHEMA = DataFrameSchema(
    {
        "season": Column(int, Check.ge(FIRST_SEASON), nullable=False),
        "round": Column(int, Check.ge(1), nullable=False),
        "raceName": Column(str, nullable=False),
        "date": Column("datetime64[ns]", nullable=False),
        "circuitId": Column(str, nullable=False),
        "driverId": Column(str, nullable=False),
        "constructorId": Column(str, nullable=False),
        "points": Column(float, Check.ge(0), nullable=False),
        # grid = 0 : depart depuis la voie des stands
        "grid": Column(float, Check.ge(0), nullable=True),
        "position": Column(float, Check.ge(1), nullable=True),
        "positionText": Column(str, nullable=False),
        "number": Column(str, nullable=False),
        "status": Column(str, nullable=False),
    },
    # Une meme course ne peut pas avoir deux fois la meme place, sauf pour une voiture partagee
    # (annees 1950 : deux pilotes, un meme numero, une meme place, comme Fangio et Fagioli en 1951)
    checks=[Check(_one_car_per_position, error="position en double dans une course (voitures differentes)")],
    unique=["season", "round", "driverId", "number"],
    strict=False,
    name="results",
)

_STANDINGS_COLUMNS = {
    "season": Column(int, Check.ge(FIRST_SEASON), nullable=False),
    "round": Column(int, Check.ge(1), nullable=False),
    # NaN : pilote exclu du classement (Schumacher 1997)
    "position": Column(float, Check.ge(1), nullable=True),
    "points": Column(float, Check.ge(0), nullable=False),
    "wins": Column(int, Check.ge(0), nullable=False),
}

DRIVER_STANDINGS_SCHEMA = DataFrameSchema(
    {**_STANDINGS_COLUMNS, "driverId": Column(str, nullable=False)},
    unique=["season", "driverId"],
    strict=False,
    name="driver_standings",
)

CONSTRUCTOR_STANDINGS_SCHEMA = DataFrameSchema(
    {**_STANDINGS_COLUMNS, "constructorId": Column(str, nullable=False)},
    unique=["season", "constructorId"],
    strict=False,
    name="constructor_standings",
)

QUALIFYING_SCHEMA = DataFrameSchema(
    {
        "season": Column(int, Check.ge(FIRST_SEASON), nullable=False),
        "round": Column(int, Check.ge(1), nullable=False),
        "driverId": Column(str, nullable=False),
        "constructorId": Column(str, nullable=False),
        "position": Column(float, Check.ge(1), nullable=True),
        "q1_s": Column(float, Check.gt(0), nullable=True),
        "q2_s": Column(float, Check.gt(0), nullable=True),
        "q3_s": Column(float, Check.gt(0), nullable=True),
    },
    unique=["season", "round", "driverId"],
    strict=False,
    name="qualifying",
)

SPRINTS_SCHEMA = DataFrameSchema(
    {
        "season": Column(int, Check.ge(2021), nullable=False),
        "round": Column(int, Check.ge(1), nullable=False),
        "driverId": Column(str, nullable=False),
        "constructorId": Column(str, nullable=False),
        "position": Column(float, Check.ge(1), nullable=True),
        "points": Column(float, Check.ge(0), nullable=False),
    },
    unique=["season", "round", "driverId"],
    strict=False,
    name="sprints",
)


def validate(df, schema):
    """Valide df contre schema ; leve pa.errors.SchemaErrors avec toutes les erreurs."""
    return schema.validate(df, lazy=True)
