import os
import joblib

_PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir, os.pardir, os.pardir))

def get_prediction(
        X_data, 
        model_path=None,
        return_proba=False
    ):
    if model_path is None:
        model_path = os.path.join(_PROJECT_ROOT, "artifacts", "model", "baseline_logistic_regression.joblib")
    elif not os.path.isabs(model_path) and not os.path.exists(model_path):
        resolved_path = os.path.join(_PROJECT_ROOT, model_path.lstrip("../").lstrip("./"))
        if os.path.exists(resolved_path):
            model_path = resolved_path

    # Drop target column if present
    for col in ['isFraud', 'isfraud']:
        if col in X_data.columns:
            X_data = X_data.drop(columns=[col])
            print(f"[INFO] Dropped target column '{col}'")
            break

    # loading model from model_path
    model = joblib.load(model_path)

    # predicting from X_data
    if return_proba and hasattr(model, "predict_proba"):
        preds = model.predict_proba(X_data)[:, 1]
    else:
        preds = model.predict(X_data)

    print('[INFO] Prediction done')
    return preds

if __name__ == "__main__":
    pass
