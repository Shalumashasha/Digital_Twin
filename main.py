from fastapi import FastAPI, HTTPException, Response
from minio import Minio
from minio.error import S3Error
import ujson
import io
import os

app = FastAPI()

# MinIO Configuration
MINIO_URL = os.getenv("MINIO_URL", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "u9A0oj3ijz8jdv4V")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "RCpuShMJTcomJQ4oEnINQps8QSfXytM8")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "catalyst-bucket") # Defaulting to something reasonable, user can change

minio_client = Minio(
    MINIO_URL,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False # Default to http for local
)

@app.get("/model/{project_id}/{asset_id}/status")
async def get_model_status(project_id: str, asset_id: str):
    # Construct object path: projectID/assetID/assetID_metadata_config.json
    # Updated to simplify structure: projectID/assetID/
    object_path = f"{project_id}/{asset_id}/{asset_id}_metadata_config.json"
    
    try:
        response = minio_client.get_object(MINIO_BUCKET, object_path)
        json_data = ujson.loads(response.read())
        response.close()
        response.release_conn()
    except S3Error as e:
        if e.code == "NoSuchKey":
             raise HTTPException(status_code=404, detail=f"Project ID '{project_id}' or Asset ID '{asset_id}' not found")
        raise HTTPException(status_code=500, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    if not json_data or asset_id not in json_data:
         raise HTTPException(status_code=404, detail=f"Asset ID '{asset_id}' not found")

    asset_obj = json_data[asset_id]
    asset_status = asset_obj.get("status", "inactive").lower()

    if asset_status == "inactive":
        return {"message": f"Asset '{asset_id}' is inactive"}

    active_subassets = []
    inactive_subassets_names = []

    for subasset_name, subasset_val in asset_obj.items():
        if subasset_name == "status":
            continue
        
        if isinstance(subasset_val, dict):
            status = subasset_val.get("status", "inactive").lower()
            if status == "inactive":
                inactive_subassets_names.append(subasset_name)
            else:
                # Inject subasset_name
                new_subasset = {"subasset_name": subasset_name}
                new_subasset.update(subasset_val)
                active_subassets.append(new_subasset)

    asset_json_obj = {
        "status": asset_status,
        "subasset": active_subassets
    }

    response_json = {}
    if inactive_subassets_names:
        response_json["message"] = f"Inactive subasset(s): {', '.join(inactive_subassets_names)}"
    
    response_json["asset"] = asset_json_obj
    
    return response_json
