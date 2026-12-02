import os
import uuid
import joblib
import numpy as np
import pandas as pd

_PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir, os.pardir, os.pardir))

def get_prediction(
        X_data, 
        model_name=None,
        return_proba=False
    ):
    resolved_model_name = model_name or "baseline_logistic_regression"
    model_path = os.path.join(_PROJECT_ROOT, "artifacts", "model", resolved_model_name + ".joblib")

    # Drop target column if present
    if 'isFraud' in X_data.columns:
        X_data = X_data.drop(columns=['isFraud'])
        print("[INFO] Dropped target column 'isFraud'")

    # loading model from model_path
    model = joblib.load(model_path)

    pred_df = pd.DataFrame()
    pred_df["prediction_id"] = [f"P{uuid.uuid4().hex[:12]}" for _ in range(len(X_data))]
    pred_df["model_version"] = resolved_model_name[:30]

    # predicting from X_data
    if return_proba and hasattr(model, "predict_proba"):
        probs = model.predict_proba(X_data)[:, 1].astype(float)
        # Clamp extreme near-zero values to 0.0 to avoid PostgreSQL REAL float underflow
        pred_df['fraud_probability'] = np.where(probs < 1e-12, 0.0, probs)
    else:
        pred_df['predicted_label'] = model.predict(X_data)

    print('[INFO] Prediction done')
    return pred_df

if __name__ == "__main__":
    pass
