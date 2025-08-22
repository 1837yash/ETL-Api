import pandas as pd
from fastapi import FastAPI, HTTPException
import os

# Initialize FastAPI app
app = FastAPI()

# Global variable to store DataFrame
df = None

# Load CSV file with error handling
def load_csv():
    global df
    try:
        if not os.path.exists("people_data.csv"):
            raise FileNotFoundError("people_data.csv file not found")
        
        df = pd.read_csv("people_data.csv")
        
        # Check if ID column exists (case-insensitive)
        if 'ID' not in df.columns and 'id' not in df.columns:
            # If neither exists, check for other possible ID columns
            id_columns = [col for col in df.columns if 'id' in col.lower()]
            if id_columns:
                print(f"Warning: Using column '{id_columns[0]}' as ID column")
                df = df.rename(columns={id_columns[0]: 'ID'})
            else:
                print("Warning: No ID column found, creating one")
                df['ID'] = range(1, len(df) + 1)
        elif 'id' in df.columns and 'ID' not in df.columns:
            # Rename 'id' to 'ID' for consistency
            df = df.rename(columns={'id': 'ID'})
        
        print(f"Successfully loaded CSV with {len(df)} records")
        print(f"Columns: {list(df.columns)}")
        
    except FileNotFoundError as e:
        print(f"Error: {e}")
        df = pd.DataFrame()  # Empty DataFrame
    except Exception as e:
        print(f"Error loading CSV: {e}")
        df = pd.DataFrame()  # Empty DataFrame

# Load the CSV when the module is imported
load_csv()

# Root endpoint
@app.get("/")
def home():
    return {"message": "Welcome to Users API 🚀"}

# Get all users
@app.get("/people_data")
def get_users():
    if df is None or df.empty:
        raise HTTPException(status_code=500, detail="No data available. Check if people_data.csv exists and is valid.")
    
    try:
        # Convert DataFrame to list of dictionaries
        records = df.fillna("").to_dict(orient="records")
        return {"data": records, "count": len(records)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error processing data: {str(e)}")

# Get single user by ID
@app.get("/people_data/{user_id}")
def get_user(user_id: int):
    if df is None or df.empty:
        raise HTTPException(status_code=500, detail="No data available. Check if people_data.csv exists and is valid.")
    
    try:
        # Filter user by ID
        user = df[df["ID"] == user_id]
        
        if not user.empty:
            # Return the first (and should be only) matching record
            user_data = user.fillna("").to_dict(orient="records")[0]
            return user_data
        else:
            raise HTTPException(status_code=404, detail=f"User with ID {user_id} not found")
            
    except KeyError:
        raise HTTPException(status_code=500, detail="ID column not found in data")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error retrieving user: {str(e)}")

# Optional: Get users with pagination
@app.get("/people_data/page/{page}")
def get_users_paginated(page: int, limit: int = 10):
    if df is None or df.empty:
        raise HTTPException(status_code=500, detail="No data available")
    
    start_idx = (page - 1) * limit
    end_idx = start_idx + limit
    
    paginated_data = df.iloc[start_idx:end_idx]
    
    if paginated_data.empty:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return {
        "data": paginated_data.fillna("").to_dict(orient="records"),
        "page": page,
        "limit": limit,
        "total_records": len(df),
        "total_pages": (len(df) + limit - 1) // limit
    }

# Run the app (for development)
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)