def transform_data(row_data):
    duration = row_data.get("Duration")
    row_data["Video_Type"] = "Unknown" if duration is None else (
        "Normal" if duration > 120 else "Shorts"
    )
    return row_data
