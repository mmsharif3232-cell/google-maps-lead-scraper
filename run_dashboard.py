"""Run the dashboard locally on http://127.0.0.1:8081"""
import uvicorn

if __name__ == "__main__":
    uvicorn.run("dashboard.app:app", host="127.0.0.1", port=8081, reload=True)
