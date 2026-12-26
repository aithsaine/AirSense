
from pydantic import BaseModel, Field, ConfigDict


class PredictionInput(BaseModel):

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "lag_1": 0.002244,
                "lag_2": 0.002018,
                "lag_3": 0.002204,
                "lag_6": 0.003137,
                "rolling_mean_3": 0.002155,
                "rolling_mean_6": 0.002479,
                "location_id": 2178,
                "sensor_id": 3916,
                "parameter_name": "no2",
                "units": "ppm"
            }
        }
    )

    # Numeric features
    lag_1: float = Field(allow_inf_nan=False)
    lag_2: float = Field(allow_inf_nan=False)
    lag_3: float = Field(allow_inf_nan=False)
    lag_6: float = Field(allow_inf_nan=False)

    rolling_mean_3: float = Field(allow_inf_nan=False)
    rolling_mean_6: float = Field(allow_inf_nan=False)

    # Categorical features
    location_id: int = Field(gt=0)
    sensor_id: int = Field(gt=0)

    parameter_name: str
    units: str


class PredictionOutput(BaseModel):

    prediction: float
    parameter_name: str
    units: str

    model_name: str
    model_version: str
