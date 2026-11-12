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

def load_splitted_data(file_path, split):

    # getting number of rows without loading the entire dataset
    n_samples = sum(1 for _ in open(file_path)) - 1

    train_end = int(n_samples * 0.70)
    val_end = int(n_samples * 0.85)

    if split == "train":
        print(f"[INFO] Loaded split: {split}")
        return pd.read_csv(file_path, nrows=train_end)

    elif split == "val":
        print(f"[INFO] Loaded split: {split}")
        return pd.read_csv(
            file_path,
            skiprows=range(1, train_end + 1),
            nrows=val_end - train_end
        )

    elif split == "test":
        print(f"[INFO] Loaded split: {split}")
        return pd.read_csv(
            file_path,
            skiprows=range(1, val_end + 1)
        )

    elif split == "all":
        df = pd.read_csv(file_path)
        print(f"[INFO] Loaded split: {split}")
        return (
            df.iloc[:train_end],
            df.iloc[train_end:val_end],
            df.iloc[val_end:]
        )
    else:
        raise ValueError(f"[ERROR] Invalid split: {split}")