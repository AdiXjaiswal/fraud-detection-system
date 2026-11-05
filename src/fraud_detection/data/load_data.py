import pandas as pd

def data_loader(file_path):
    try:
        data = pd.read_csv(file_path)
        print("[INFO] Data loaded successfully.")
        print(f"[INFO] Loaded data from {file_path}")
        return data
    except Exception as e:
        print(f"[ERROR] Error Occured: {e}")
        return None
