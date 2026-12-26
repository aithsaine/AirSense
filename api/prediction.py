
import math

import pandas as pd

from api.schemas import PredictionInput, PredictionOutput


def make_prediction(model, data: PredictionInput, metadata: dict) -> PredictionOutput:
    # Convertir les données Pydantic en DataFrame
    features = pd.DataFrame([data.model_dump()])

    # Utiliser le pipeline MLflow complet
    prediction = model.predict(features)

    # Vérifier le résultat
    value = float(prediction[0])

    if not math.isfinite(value):
        raise ValueError("The model returned a non-finite prediction.")

    return PredictionOutput(
        prediction=value,
        parameter_name=data.parameter_name,
        units=data.units,
        model_name=metadata["model_name"],
        model_version=metadata["model_version"]
    )
