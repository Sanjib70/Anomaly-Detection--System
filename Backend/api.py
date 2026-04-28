from fastapi import FastAPI
from query import BlockchainQuery  

app = FastAPI()

# Initialize query client
query_client = BlockchainQuery()


# ----------------------------
# GET ALL LOGS
# ----------------------------
@app.get("/logs")
async def get_logs():
    logs = await query_client.query_all_logs()
    return {
        "count": len(logs),
        "logs": logs
    }


# ----------------------------
# GET ANOMALIES
# ----------------------------
@app.get("/anomalies")
async def get_anomalies():
    anomalies = await query_client.query_all_anomalies()
    return {
        "count": len(anomalies),
        "anomalies": anomalies
    }


# ----------------------------
# GET STATS
# ----------------------------
@app.get("/stats")
async def get_stats():
    logs = await query_client.query_all_logs()
    anomalies = [log for log in logs if log.get("is_anomaly")]

    return {
        "total_logs": len(logs),
        "total_anomalies": len(anomalies),
        "normal": len(logs) - len(anomalies)
    }