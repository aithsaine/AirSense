
import os
import joblib
import mlflow
import mlflow.sklearn
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

from sklearn.model_selection import train_test_split
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import StandardScaler, OneHotEncoder
from sklearn.pipeline import Pipeline
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    accuracy_score,
    precision_score,
    recall_score,
    f1_score,
    classification_report,
    confusion_matrix
)

# 1. Configuration
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_PATH = os.path.join(BASE_DIR, "dataset", "dataset.csv")
MODEL_DIR = os.path.join(BASE_DIR, "MLOPS", "models")

os.makedirs(MODEL_DIR, exist_ok=True)

# À remplacer par le véritable nom de la colonne cible
TARGET = "status"

# 2. Chargement
df = pd.read_csv(DATA_PATH)

print("\nDistribution des classes :")
print(df["status"].value_counts())

print("\nValeurs manquantes :")
print(df.isnull().sum())

print("Dimensions :", df.shape)
print("\nColonnes :")
print(df.columns.tolist())

# 3. Nettoyage
df = df.drop_duplicates()
df = df.dropna(subset=[TARGET])

X = df.drop(columns=[TARGET])
y = df[TARGET]

# Ne pas utiliser les identifiants comme variables prédictives
columns_to_drop = [
    col for col in ["location_id", "location_name", "sensor_id"]
    if col in X.columns
]
X = X.drop(columns=columns_to_drop)

# Extraction de caractéristiques temporelles
if "datetime_utc" in X.columns:
    dt = pd.to_datetime(X["datetime_utc"], errors="coerce")
    X["hour"] = dt.dt.hour
    X["day"] = dt.dt.day
    X["month"] = dt.dt.month
    X = X.drop(columns=["datetime_utc"])

# 4. Préparation des variables
numeric_features = X.select_dtypes(include=["number"]).columns.tolist()
categorical_features = X.select_dtypes(
    include=["object", "category", "bool"]
).columns.tolist()

numeric_pipeline = Pipeline([
    ("imputer", SimpleImputer(strategy="median")),
    ("scaler", StandardScaler())
])

categorical_pipeline = Pipeline([
    ("imputer", SimpleImputer(strategy="most_frequent")),
    ("encoder", OneHotEncoder(handle_unknown="ignore"))
])

preprocessor = ColumnTransformer([
    ("num", numeric_pipeline, numeric_features),
    ("cat", categorical_pipeline, categorical_features)
])

# 5. Séparation entraînement / test
X_train, X_test, y_train, y_test = train_test_split(
    X, y,
    test_size=0.20,
    random_state=42,
    stratify=y
)

# 6. Modèle Logistic Regression
model = Pipeline([
    ("preprocessor", preprocessor),
    ("classifier", LogisticRegression(
        max_iter=1000,
        class_weight="balanced",
        random_state=42
    ))
])

# 7. MLflow Tracking
mlflow.set_experiment("AirSense_Logistic_Regression")

with mlflow.start_run(run_name="LogisticRegression_v1"):

    model.fit(X_train, y_train)

    predictions = model.predict(X_test)

    accuracy = accuracy_score(y_test, predictions)
    precision = precision_score(
        y_test, predictions, average="weighted", zero_division=0
    )
    recall = recall_score(
        y_test, predictions, average="weighted", zero_division=0
    )
    f1 = f1_score(
        y_test, predictions, average="weighted", zero_division=0
    )

    # 8. Tracking des paramètres et métriques
    mlflow.log_param("model", "LogisticRegression")
    mlflow.log_param("max_iter", 1000)
    mlflow.log_param("test_size", 0.20)
    mlflow.log_param("random_state", 42)

    mlflow.log_metric("accuracy", accuracy)
    mlflow.log_metric("precision", precision)
    mlflow.log_metric("recall", recall)
    mlflow.log_metric("f1_score", f1)

    print("\n===== RESULTATS =====")
    print("Accuracy :", accuracy)
    print("Precision:", precision)
    print("Recall   :", recall)
    print("F1-score :", f1)

    print("\nRapport de classification :")
    print(classification_report(y_test, predictions, zero_division=0))

    # 9. Matrice de confusion
    cm = confusion_matrix(y_test, predictions)

    plt.figure(figsize=(8, 6))
    sns.heatmap(cm, annot=True, fmt="d", cmap="Blues")
    plt.title("Matrice de confusion - Logistic Regression")
    plt.xlabel("Prédictions")
    plt.ylabel("Valeurs réelles")
    plt.tight_layout()

    cm_path = os.path.join(MODEL_DIR, "confusion_matrix.png")
    plt.savefig(cm_path)
    plt.close()

    mlflow.log_artifact(cm_path)

    # 10. Sauvegarde du modèle
    model_path = os.path.join(MODEL_DIR, "logistic_regression.pkl")
    joblib.dump(model, model_path)

    mlflow.sklearn.log_model(
        model,
        artifact_path="logistic_regression_model"
    )

    print("\nModèle sauvegardé :", model_path)
    print("Run ID :", mlflow.active_run().info.run_id)
